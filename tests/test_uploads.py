"""Synthetic SQLite tests for the incremental upload tracker."""

import sqlite3
from contextlib import closing

import pytest

import uploads
from exporter import Sample, open_ro
from uploads import UploadTracker


def execute(path, sql):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db:
        db.executescript(sql)


@pytest.fixture
def tracker(tmp_path):
    execute(tmp_path / "db/config.sqlite", """
        CREATE TABLE connection_table (id INTEGER PRIMARY KEY, status INTEGER);
        INSERT INTO connection_table VALUES (1,1),(2,1),(3,0);
        CREATE TABLE session_table (id INTEGER, conn_id INTEGER, share_name TEXT,
                                    sync_folder TEXT, removed_time INTEGER);
        INSERT INTO session_table VALUES (4,1,'data','/work/',NULL),
                                         (5,2,'other','/',0), (6,1,'archive','/',0);
    """)
    execute(tmp_path / "db/history.sqlite", """
        CREATE TABLE history_table (id INTEGER PRIMARY KEY, conn_id INTEGER, sess_id INTEGER,
            action INTEGER, file_type INTEGER, log_level INTEGER, error_code INTEGER, path TEXT);
        INSERT INTO history_table VALUES (23,1,4,2,0,0,0,'/volume1/data/work/x');
    """)
    for session, size in [(4, 97), (5, 15)]:
        execute(tmp_path / f"session/{session}/event-db.sqlite", f"""
            CREATE TABLE event_info (path TEXT UNIQUE, local_file_size INTEGER);
            INSERT INTO event_info VALUES ('/x',{size}),('/empty',0);
        """)
    return UploadTracker(str(tmp_path), open_ro, Sample)


def test_baseline_idle_and_incremental(tracker, tmp_path):
    initial = tracker.collect().render()
    assert 'cloudsync_upload_files_total{conn_id="1"} 0\n' in initial
    assert 'cloudsync_upload_bytes_total{conn_id="2"} 0\n' in initial
    assert 'conn_id="3"' not in initial
    execute(tmp_path / "db/history.sqlite", """
        INSERT INTO history_table VALUES
          (24,1,4,2,0,0,0,'/volume1/data/work/x'),
          (25,1,4,2,0,0,0,'/volume1/data/work/empty'),
          (26,1,4,2,1,0,0,'/volume1/data/work/x'),
          (27,1,4,2,0,1,0,'/volume1/data/work/x'),
          (28,1,4,2,0,0,-1,'/volume1/data/work/x'),
          (29,1,4,1,0,0,0,'/volume1/data/work/x'),
          (30,2,5,2,0,0,0,'/volume2/other/x');
    """)
    text = tracker.collect().render()
    assert 'cloudsync_upload_files_total{conn_id="1"} 2\n' in text
    assert 'cloudsync_upload_repeat_skipped_total{conn_id="1"} 2\n' in text
    assert 'cloudsync_upload_bytes_total{conn_id="1"} 97\n' in text
    assert 'cloudsync_upload_unknown_size_files_total{conn_id="1"} 0\n' in text
    assert 'cloudsync_upload_bytes_total{conn_id="2"} 15\n' in text
    assert 'cloudsync_upload_history_gaps_total 0\n' in text
    assert "/volume" not in text
    assert tracker.collect().render() == text


def test_partial_rotation_missing_size_and_reset(tracker, tmp_path):
    tracker.collect()
    path = tmp_path / "db/history.sqlite"
    execute(path, """
        INSERT INTO history_table VALUES
          (24,1,4,2,0,0,0,'/volume1/data/work/missing'),
          (27,1,4,2,0,0,0,'/volume1/data/working/x'),
          (28,1,6,2,0,0,0,'/volume1/archive/x'),
          (29,2,5,2,0,0,0,'/volume2/other/x');
    """)
    text = tracker.collect().render()
    assert 'cloudsync_upload_unknown_size_files_total{conn_id="1"} 3\n' in text
    assert 'cloudsync_upload_files_total{conn_id="1"} 3\n' in text
    assert 'cloudsync_upload_history_gaps_total 2\n' in text
    assert 'cloudsync_upload_bytes_total{conn_id="2"} 15\n' in text
    assert not (tmp_path / "session/6/event-db.sqlite").exists()
    execute(path, "DELETE FROM history_table;")
    assert tracker.collect().render() == text
    execute(path, "INSERT INTO history_table VALUES (1,2,5,2,0,0,0,'/volume2/other/x');")
    assert 'cloudsync_upload_bytes_total{conn_id="2"} 30\n' in tracker.collect().render()


def test_repeat_window_uses_event_time_and_full_identity(tracker, tmp_path):
    path = tmp_path / "db/history.sqlite"
    execute(path, "ALTER TABLE history_table ADD COLUMN time INTEGER DEFAULT 1000;")
    assert 'cloudsync_upload_repeats_total{conn_id="1"} 0\n' in tracker.collect().render()
    execute(path, """
        INSERT INTO history_table VALUES
          (24,1,4,2,0,0,0,'/volume1/data/work/x',1010),
          (25,1,6,2,0,0,0,'/volume1/data/work/x',1011),
          (26,2,4,2,0,0,0,'/volume1/data/work/x',1012),
          (27,1,4,2,0,0,0,'/volume1/data/work/y',1013),
          (28,1,4,2,0,0,1,'/volume1/data/work/x',1309),
          (29,1,4,2,0,0,0,'/volume1/data/work/x',1311);
    """)
    text = tracker.collect().render()
    assert 'cloudsync_upload_repeats_total{conn_id="1"} 0\n' in text
    assert 'cloudsync_upload_repeats_total{conn_id="2"} 0\n' in text
    execute(tmp_path / "session/4/event-db.sqlite", "UPDATE event_info SET local_file_size=35;")
    execute(path, """
        INSERT INTO history_table VALUES
          (30,1,4,2,0,0,0,'/volume1/data/work/x',1611),
          (31,1,4,2,0,0,0,'/volume1/data/work/x',1611),
          (32,1,4,2,0,0,0,'/volume1/data/work/x',1910),
          (33,1,4,2,0,0,0,'/volume1/data/work/x',2211);
    """)
    text = tracker.collect().render()
    assert 'cloudsync_upload_repeats_total{conn_id="1"} 3\n' in text
    assert 'cloudsync_upload_repeat_skipped_total{conn_id="1"} 0\n' in text
    assert tracker.collect().render() == text
    assert len(tracker.recent) == 1
    assert "/volume" not in repr(tracker.recent) + text


def test_repeat_capacity_history_gap_and_replacement(tracker, tmp_path, monkeypatch):
    monkeypatch.setattr(uploads, "MAX_RECENT_UPLOADS", 2)
    path = tmp_path / "db/history.sqlite"
    execute(path, "ALTER TABLE history_table ADD COLUMN time INTEGER;")
    tracker.collect()
    execute(path, """
        INSERT INTO history_table VALUES
          (24,1,4,2,0,0,0,'/volume1/data/work/a',500),
          (25,1,4,2,0,0,0,'/volume1/data/work/b',501),
          (26,1,4,2,0,0,0,'/volume1/data/work/a',502),
          (28,2,5,2,0,0,0,'/volume2/other/x',503),
          (29,1,4,2,0,0,0,'/volume1/data/work/a',501),
          (30,1,4,2,0,0,0,NULL,505);
    """)
    text = tracker.collect().render()
    assert 'cloudsync_upload_repeat_evictions_total{conn_id="1"} 1\n' in text
    assert 'cloudsync_upload_repeat_evictions_total{conn_id="2"} 0\n' in text
    assert 'cloudsync_upload_repeat_skipped_total{conn_id="1"} 2\n' in text
    assert 'cloudsync_upload_repeats_total{conn_id="1"} 1\n' in text
    assert 'cloudsync_upload_history_gaps_total 1\n' in text
    assert len(tracker.recent) == 2
    execute(path, "DELETE FROM history_table;")
    assert tracker.collect().render() == text
    assert not tracker.recent
    execute(path, "INSERT INTO history_table VALUES (1,1,4,2,0,0,0,'/volume1/data/work/a',507);")
    assert 'cloudsync_upload_repeats_total{conn_id="1"} 1\n' in tracker.collect().render()
