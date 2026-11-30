"""Tests raft snapshots behavior and its edge cases."""
import json
import random

import pytest

from server.ray_app.consensus.clock import FakeClock
from server.ray_app.consensus.messages import InstallSnapshot, LogEntry, RequestVote
from server.ray_app.consensus.node import RaftNode, Role
from server.ray_app.consensus.storage import SQLiteStorage
from server.ray_app.consensus.transport import InMemoryNetwork
from server.ray_app.state import CalendarState


class Counter:
    """Tiny deterministic state machine with a JSON snapshot format."""

    def __init__(self):
        """Initialize the instance and its required state."""
        self.value = 0

    def apply(self, command):
        """Apply a command and return its result."""
        self.value += int(command.get("delta", 1))
        return {"value": self.value}

    def snapshot(self) -> bytes:
        """Serialize the current state for durable snapshot storage."""
        return json.dumps(
            {"value": self.value}, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")

    def restore(self, data: bytes) -> None:
        """Replace the current state with the supplied snapshot."""
        self.value = int(json.loads(data.decode("utf-8"))["value"])


def cluster(size: int = 5, seed: int = 7):
    """Create a test Raft cluster with the supplied state machine."""
    clock = FakeClock()
    network = InMemoryNetwork()
    nodes = {}
    machines = {}
    for index in range(size):
        node_id = f"n{index}"
        peers = [f"n{other}" for other in range(size) if other != index]
        machine = Counter()
        node = RaftNode(
            node_id,
            peers,
            network,
            clock=clock,
            random_source=random.Random(seed + index),
            apply_command=machine.apply,
            snapshot_provider=machine.snapshot,
            snapshot_restorer=machine.restore,
        )
        nodes[node_id] = node
        machines[node_id] = machine
        network.register(node_id, node.handle_message)
    return clock, network, nodes, machines


def elect_leader(clock, nodes, leader_id: str = "n0"):
    """Elect leader."""
    clock.advance(1.0)
    nodes[leader_id].tick()
    assert nodes[leader_id].role is Role.LEADER


def test_take_snapshot_compacts_applied_prefix():
    """Verify that take snapshot compacts applied prefix."""
    clock, _, nodes, machines = cluster()
    elect_leader(clock, nodes)
    for _ in range(3):
        assert nodes["n0"].propose({"delta": 1}) is not None

    assert nodes["n0"].take_snapshot() is True
    assert nodes["n0"].log.snapshot_index == 3
    assert nodes["n0"].log.snapshot_term == 1
    assert nodes["n0"].log.entries == []
    assert nodes["n0"].status()["snapshot_index"] == 3
    assert nodes["n0"].take_snapshot() is False
    assert machines["n0"].value == 3


def test_lagging_follower_installs_snapshot_and_catches_up():
    """Verify that lagging follower installs snapshot and catches up."""
    clock, network, nodes, machines = cluster()
    elect_leader(clock, nodes)
    network.cut("n0", "n4")
    for _ in range(3):
        assert nodes["n0"].propose({"delta": 1}) is not None
    assert machines["n4"].value == 0

    assert nodes["n0"].take_snapshot() is True
    network.heal()
    assert nodes["n0"].propose({"delta": 1}) is not None
    nodes["n0"].send_heartbeats()

    assert nodes["n4"].log.snapshot_index == 3
    assert nodes["n4"].log.snapshot_term == 1
    assert nodes["n4"].log.entries == [LogEntry(4, 1, {"delta": 1})]
    assert nodes["n4"].commit_index == 4
    assert nodes["n4"].last_applied == 4
    assert machines["n4"].value == 4


def test_stale_snapshot_term_is_rejected():
    """Verify that stale snapshot term is rejected."""
    _, _, nodes, _ = cluster()
    node = nodes["n0"]
    node.handle_request_vote(
        RequestVote(term=2, candidate_id="n1", last_log_index=0, last_log_term=0)
    )
    response = node.handle_install_snapshot(
        InstallSnapshot(
            term=1,
            leader_id="n1",
            last_included_index=1,
            last_included_term=1,
            data=b'{"value":1}',
        )
    )
    assert response.success is False
    assert node.log.snapshot_index == 0


def test_snapshot_below_commit_index_is_ignored():
    """Verify that snapshot below commit index is ignored."""
    clock, _, nodes, machines = cluster()
    elect_leader(clock, nodes)
    assert nodes["n0"].propose({"delta": 1}) is not None
    nodes["n0"].send_heartbeats()
    follower = nodes["n1"]
    assert follower.commit_index == 1
    before = follower.log.entries

    response = follower.handle_install_snapshot(
        InstallSnapshot(
            term=1,
            leader_id="n0",
            last_included_index=1,
            last_included_term=1,
            data=b'{"value":99}',
        )
    )
    assert response.success is True
    assert follower.log.entries == before
    assert machines["n1"].value == 1


def test_save_snapshot_drops_compacted_entries(tmp_path):
    """Verify that save snapshot drops compacted entries."""
    path = tmp_path / "raft.db"
    with SQLiteStorage(path) as storage:
        storage.save_meta(1, "n0")
        storage.save_log(
            [
                LogEntry(1, 1, {"msg_id": "m1"}),
                LogEntry(2, 1, {"msg_id": "m2"}),
                LogEntry(3, 1, {"msg_id": "m3"}),
            ]
        )
        storage.save_snapshot(2, 1, b'{"value":2}')

        assert storage.load_snapshot() == (2, 1, b'{"value":2}')
        assert storage.load_meta()["snapshot_index"] == 2
        assert storage.load_log() == [LogEntry(3, 1, {"msg_id": "m3"})]


def test_snapshot_without_restorer_fails_fast(tmp_path):
    """Verify that snapshot without restorer fails fast."""
    path = tmp_path / "raft.db"
    storage = SQLiteStorage(path)
    storage.save_snapshot(1, 1, b'{"value":2}')
    try:
        with pytest.raises(ValueError, match="snapshot restorer"):
            RaftNode(
                "n0",
                [],
                InMemoryNetwork(),
                clock=FakeClock(),
                storage=storage,
            )
    finally:
        storage.close()


def test_snapshot_survives_restart_and_restores_state(tmp_path):
    """Verify that snapshot survives restart and restores state."""
    path = tmp_path / "raft.db"
    machine = Counter()
    storage = SQLiteStorage(path)
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        apply_command=machine.apply,
        storage=storage,
        snapshot_provider=machine.snapshot,
        snapshot_restorer=machine.restore,
    )
    node.start_election()
    assert node.propose({"delta": 2}) == {"value": 2}
    assert node.take_snapshot() is True
    storage.close()

    storage = SQLiteStorage(path)
    try:
        assert storage.load_snapshot() == (1, 1, b'{"value":2}')
        restored = Counter()
        restarted = RaftNode(
            "n0",
            [],
            InMemoryNetwork(),
            clock=FakeClock(),
            apply_command=restored.apply,
            storage=storage,
            snapshot_provider=restored.snapshot,
            snapshot_restorer=restored.restore,
        )
        assert restarted.log.snapshot_index == 1
        assert restarted.log.snapshot_term == 1
        assert restarted.log.entries == []
        assert restarted.commit_index == 1
        assert restarted.last_applied == 1
        assert restored.value == 2
    finally:
        storage.close()


def test_restart_and_new_leader_commits_recovered_calendar_state(tmp_path):
    """Verify that restart and new leader commits recovered calendar state."""
    clock = FakeClock()
    network = InMemoryNetwork()
    node_ids = ("n0", "n1", "n2")

    def create_replicas():
        """Create replicas."""
        nodes = {}
        machines = {}
        storages = {}
        for node_id in node_ids:
            machine = CalendarState()
            storage = SQLiteStorage(tmp_path / f"{node_id}.db")
            node = RaftNode(
                node_id,
                [peer for peer in node_ids if peer != node_id],
                network,
                clock=clock,
                random_source=random.Random(20 + int(node_id[1:])),
                apply_command=machine.apply,
                storage=storage,
                snapshot_provider=machine.snapshot,
                snapshot_restorer=machine.restore,
            )
            network.register(node_id, node.handle_message)
            nodes[node_id] = node
            machines[node_id] = machine
            storages[node_id] = storage
        return nodes, machines, storages

    nodes, _, storages = create_replicas()
    nodes["n0"].start_election()
    command = {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": "01J00000000000000000000050",
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000051",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"kind": "personal", "title": "Recovered"},
    }
    assert nodes["n0"].propose(command)["code"] == 200
    nodes["n0"].send_heartbeats()
    for node_id in node_ids:
        storages[node_id].close()
        network.unregister(node_id)

    restarted, machines, storages = create_replicas()
    try:
        assert all(node.commit_index == node.last_applied == 0 for node in restarted.values())
        restarted["n1"].start_election()

        assert restarted["n1"].role is Role.LEADER
        assert restarted["n1"].commit_index == 2
        assert restarted["n1"].last_applied == 2
        assert command["uid"] in machines["n1"].fsm.events
        assert machines["n1"].fsm.applied_index == 1
        assert len(machines["n1"].fsm.log) == 1
        assert all(
            command["uid"] in machine.fsm.events for machine in machines.values()
        )
        noop = restarted["n1"].log.entry(2)
        assert noop.command == {"_raft_internal": "noop"}
        assert noop.term == 2
        assert restarted["n1"]._results[2] == {"ok": True, "internal": "noop"}
    finally:
        for storage in storages.values():
            storage.close()


def test_snapshot_threshold_compacts_automatically(tmp_path):
    """Verify that snapshot threshold compacts automatically."""
    path = tmp_path / "raft.db"
    machine = Counter()
    storage = SQLiteStorage(path)
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        apply_command=machine.apply,
        storage=storage,
        snapshot_provider=machine.snapshot,
        snapshot_restorer=machine.restore,
        snapshot_threshold=2,
    )
    try:
        node.start_election()
        for _ in range(3):
            assert node.propose({"delta": 1}) is not None

        assert node.log.snapshot_index == 3
        assert node.log.entries == []
        assert storage.load_snapshot() == (3, 1, b'{"value":3}')
        assert storage.load_log() == []
    finally:
        storage.close()


class _FailingSnapshotStorage:
    """Storage whose snapshot write always fails."""

    def load_meta(self):
        """Load meta."""
        return {}

    def save_meta(self, *args, **kwargs):
        """Persist meta."""
        pass

    def load_log(self):
        """Load log."""
        return []

    def save_log(self, *args, **kwargs):
        """Persist log."""
        pass

    def save_snapshot(self, *args, **kwargs):
        """Persist snapshot."""
        raise OSError("disk full")

    def load_snapshot(self):
        """Load snapshot."""
        return None


class _FailingLogClearStorage(_FailingSnapshotStorage):
    """Storage whose snapshot write succeeds but whose log clear fails."""

    def save_snapshot(self, *args, **kwargs):
        """Persist snapshot."""
        pass

    def save_log(self, *args, **kwargs):
        """Persist log."""
        raise OSError("disk full")


def test_failed_snapshot_persistence_does_not_restore_the_state_machine():
    """Verify that failed snapshot persistence does not restore the state machine."""
    restored = []
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=_FailingSnapshotStorage(),
        snapshot_restorer=restored.append,
    )

    with pytest.raises(OSError, match="disk full"):
        node.handle_install_snapshot(
            InstallSnapshot(
                term=1,
                leader_id="n1",
                last_included_index=5,
                last_included_term=1,
                data=b'{"value":5}',
            )
        )

    assert restored == []
    assert node.log.snapshot_index == 0
    assert node.commit_index == 0
    assert node.last_applied == 0


def test_failed_log_clear_does_not_restore_the_state_machine():
    """Verify that failed log clear does not restore the state machine."""
    restored = []
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=_FailingLogClearStorage(),
        snapshot_restorer=restored.append,
    )

    with pytest.raises(OSError, match="disk full"):
        node.handle_install_snapshot(
            InstallSnapshot(
                term=1,
                leader_id="n1",
                last_included_index=5,
                last_included_term=1,
                data=b'{"value":5}',
            )
        )

    assert restored == []
    assert node.log.snapshot_index == 0
    assert node.commit_index == 0
    assert node.last_applied == 0
