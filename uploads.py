"""Lightweight upload accounting for the rolling Cloud Sync history.

The local index estimates bytes of completed files, not wire traffic or
progress on in-flight files. No user files are opened and no paths exported.
"""

import hashlib
import os
import sqlite3
from collections import Counter, OrderedDict, defaultdict
from contextlib import closing

REPEAT_WINDOW_SECONDS = 300
MAX_RECENT_UPLOADS = 65_536


class UploadTracker:
    """Poll from one background worker, independently of full index scans."""

    def __init__(self, repo, open_ro, sample_factory):
        self.repo = repo
        self.open_ro = open_ro
        self.sample_factory = sample_factory
        self.last_id = None
        self.files = Counter()
        self.sizes = Counter()
        self.unknown = Counter()
        self.gaps = 0
        self.recent = OrderedDict()
        self.repeats = Counter()
        self.evictions = Counter()
        self.skipped = Counter()

    def _config(self):
        with closing(self.open_ro(os.path.join(self.repo, "db", "config.sqlite"))) as db:
            active = [r[0] for r in db.execute(
                "SELECT id FROM connection_table WHERE status=1 ORDER BY id"
            )]
            sessions = {}
            for sid, cid, share, folder in db.execute(
                "SELECT id, conn_id, share_name, sync_folder FROM session_table "
                "WHERE NOT COALESCE(removed_time, 0)"
            ):
                parts = (share.strip("/"), (folder or "").strip("/"))
                sessions[cid, sid] = "/".join(part for part in parts if part) + "/"
            return active, sessions

    def _history(self):
        with closing(self.open_ro(os.path.join(self.repo, "db", "history.sqlite"))) as db:
            db.execute("BEGIN")
            end = db.execute("SELECT MAX(id) FROM history_table").fetchone()[0] or 0
            if self.last_id is None or end <= self.last_id:
                # A new or replaced database establishes a fresh baseline.
                return end, [], 0
            # IDs are shared across connections. Include non-upload events in
            # the gap calculation, even when only one connection rotated.
            # Keep file and byte counters useful on schemas lacking event time.
            has_time = any(r[1] == "time" for r in db.execute("PRAGMA table_info(history_table)"))
            stamp = "time" if has_time else "NULL"
            rows = db.execute(
                f"SELECT conn_id, sess_id, {stamp}, CASE WHEN action=2 AND file_type=0 "
                "AND log_level=0 AND error_code=0 THEN COALESCE(path, '') END "
                "FROM history_table WHERE id>? ORDER BY id", (self.last_id,)
            ).fetchall()
            return end, rows, end - self.last_id - len(rows)

    def _remember(self, cid, sid, stamp, path):
        # History IDs disambiguate completions in the same second. Never retain
        # paths or export path-level labels. A modified file can also be a repeat.
        if not path or sid is None or not isinstance(stamp, int) or stamp <= 0:
            self.skipped[cid] += 1
            return
        cutoff = stamp - REPEAT_WINDOW_SECONDS
        while self.recent and next(iter(self.recent.values())) < cutoff:
            self.recent.popitem(last=False)
        key = (cid, sid, hashlib.blake2b(path.encode(), digest_size=16).digest())
        previous = self.recent.get(key)
        if previous is not None:
            if previous > stamp:
                # Out-of-order time cannot establish an earlier completion.
                self.skipped[cid] += 1
                return
            if previous >= cutoff:
                self.repeats[cid] += 1
            self.recent.move_to_end(key)
        self.recent[key] = stamp
        if len(self.recent) > MAX_RECENT_UPLOADS:
            evicted, _ = self.recent.popitem(last=False)
            self.evictions[evicted[0]] += 1

    def _sizes(self, sid, paths):
        total = known = 0
        try:
            index = os.path.join(self.repo, "session", str(int(sid)), "event-db.sqlite")
            with closing(self.open_ro(index)) as db:
                db.execute("PRAGMA busy_timeout=250")
                db.execute("BEGIN")
                for path in paths:
                    row = db.execute(
                        "SELECT local_file_size FROM event_info WHERE path=?", (path,)
                    ).fetchone()
                    if row and isinstance(row[0], int) and row[0] >= 0:
                        total += row[0]
                        known += 1
        except (sqlite3.Error, OSError):
            # One missing or busy index must not hide another session's uploads.
            pass
        return total, known

    def collect(self):
        active, sessions = self._config()
        end, rows, gaps = self._history()
        files = Counter()
        sizes = Counter()
        known = Counter()
        batches = defaultdict(list)
        for cid, sid, _stamp, path in rows:
            if path is None or cid not in active:
                continue
            files[cid] += 1
            prefix = sessions.get((cid, sid))
            # The history stores /volumeN/share/folder/file, the session
            # index stores /file. Require a complete folder boundary.
            relative = path.split("/", 2)[-1]
            if prefix and relative.startswith(prefix):
                batches[cid, sid].append("/" + relative[len(prefix):])
        for (cid, sid), paths in batches.items():
            total, count = self._sizes(sid, paths)
            sizes[cid] += total
            known[cid] += count

        if self.last_id is not None and end < self.last_id:
            self.recent.clear()
        for cid, sid, stamp, path in rows:
            if path is not None and cid in active:
                self._remember(cid, sid, stamp, path)
        self.files.update(files)
        self.sizes.update(sizes)
        self.unknown.update(files - known)
        self.gaps += gaps
        self.last_id = end
        s = self.sample_factory()
        for cid in active:
            labels = {"conn_id": cid}
            s.add("cloudsync_upload_files_total", "counter",
                  "Successful file uploads observed since startup", labels, self.files[cid])
            s.add("cloudsync_upload_repeats_total", "counter",
                  "Uploads of the same session and path within 300s of the previous upload",
                  labels, self.repeats[cid])
            s.add("cloudsync_upload_repeat_evictions_total", "counter",
                  "Entries displaced by the repeat tracker capacity limit",
                  labels, self.evictions[cid])
            s.add("cloudsync_upload_repeat_skipped_total", "counter",
                  "Uploads with missing identity or unusable history time for repeat detection",
                  labels, self.skipped[cid])
            s.add("cloudsync_upload_bytes_total", "counter",
                  "Estimated local payload bytes of completed uploads", labels, self.sizes[cid])
            s.add("cloudsync_upload_unknown_size_files_total", "counter",
                  "Successful uploads without a known local size", labels, self.unknown[cid])
        s.add("cloudsync_upload_history_gaps_total", "counter",
              "History IDs missed by the upload tracker across all actions", {}, self.gaps)
        return s
