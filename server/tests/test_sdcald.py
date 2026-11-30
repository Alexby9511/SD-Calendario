"""Tests sdcald behavior and its edge cases."""
from server.cmd.sdcald import _scan_existing_raft_db_indices
from server.ray_app.consensus.messages import LogEntry
from server.ray_app.consensus.storage import SQLiteStorage


def test_scan_existing_raft_databases_prefers_the_latest_replica_state(tmp_path):
    """Verify that scan existing raft databases prefers the latest replica state."""
    database = tmp_path / "n0.db"
    storage = SQLiteStorage(database)
    try:
        storage.save_meta(3, None, snapshot_index=4, snapshot_term=2)
        storage.save_log([LogEntry(index=5, term=3, command={"type": "REQUEST"})])

        assert _scan_existing_raft_db_indices(str(tmp_path)) == {"n0": (5, 3)}
    finally:
        storage.close()
