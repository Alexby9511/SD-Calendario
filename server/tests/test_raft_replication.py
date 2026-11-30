"""Tests raft replication behavior and its edge cases."""
import random

import pytest

from server.ray_app.consensus.clock import FakeClock
from server.ray_app.consensus.node import NotLeaderError, RaftNode, Role
from server.ray_app.consensus.transport import InMemoryNetwork
from server.ray_app.fsm import CalendarFSM
from server.ray_app.state import CalendarState


class Recorder:
    """State-machine test double that records applied commands."""
    def __init__(self):
        """Initialize the instance and its required state."""
        self.applied = []

    def apply(self, command):
        """Apply a command and return its result."""
        self.applied.append(command)
        return {"ok": True, "value": command}


def cluster(size: int = 5, seed: int = 7, apply_factory=None):
    """Create a test Raft cluster and its replicas."""
    clock = FakeClock()
    network = InMemoryNetwork()
    nodes = {}
    machines = {}
    factory = apply_factory or Recorder
    for index in range(size):
        node_id = f"n{index}"
        peers = [f"n{other}" for other in range(size) if other != index]
        machine = factory()
        node = RaftNode(
            node_id,
            peers,
            network,
            clock=clock,
            random_source=random.Random(seed + index),
            apply_command=machine.apply,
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


def request_command(msg_id: str):
    """Build a request command for the test cluster."""
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": msg_id,
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000001",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"title": "Diseño"},
    }


def test_propose_commits_and_applies_with_majority():
    """Verify that propose commits and applies with majority."""
    clock, _, nodes, machines = cluster()
    elect_leader(clock, nodes)

    result = nodes["n0"].propose({"msg_id": "m1"})
    assert result == {"ok": True, "value": {"msg_id": "m1"}}
    assert nodes["n0"].commit_index == 1
    assert nodes["n0"].last_applied == 1
    assert machines["n0"].applied == [{"msg_id": "m1"}]

    nodes["n0"].send_heartbeats()
    for node_id, node in nodes.items():
        assert node.commit_index == 1
        assert node.last_applied == 1
        assert machines[node_id].applied == [{"msg_id": "m1"}]


def test_propose_without_quorum_does_not_commit():
    """Verify that propose without quorum does not commit."""
    clock, network, nodes, machines = cluster()
    elect_leader(clock, nodes)
    for peer in ("n2", "n3", "n4"):
        network.cut("n0", peer)

    assert nodes["n0"].propose({"msg_id": "m1"}) is None
    assert nodes["n0"].commit_index == 0
    assert nodes["n0"].last_applied == 0
    assert machines["n0"].applied == []
    assert nodes["n0"].log.last_index == 1


def test_follower_catches_up_after_partition():
    """Verify that follower catches up after partition."""
    clock, network, nodes, machines = cluster()
    elect_leader(clock, nodes)
    for peer in nodes:
        if peer != "n2":
            network.cut("n2", peer)

    assert nodes["n0"].propose({"msg_id": "m1"}) is not None
    assert nodes["n2"].last_applied == 0

    network.heal()
    nodes["n0"].send_heartbeats()
    assert nodes["n2"].commit_index == 1
    assert machines["n2"].applied == [{"msg_id": "m1"}]


def test_follower_cannot_propose():
    """Verify that follower cannot propose."""
    clock, _, nodes, _ = cluster()
    elect_leader(clock, nodes)
    with pytest.raises(NotLeaderError):
        nodes["n1"].propose({"msg_id": "m1"})


def test_commands_apply_in_order_on_every_replica():
    """Verify that commands apply in order on every replica."""
    clock, _, nodes, machines = cluster()
    elect_leader(clock, nodes)
    for index in range(3):
        assert nodes["n0"].propose({"msg_id": f"m{index}"}) is not None

    nodes["n0"].send_heartbeats()
    expected = [{"msg_id": "m0"}, {"msg_id": "m1"}, {"msg_id": "m2"}]
    for machine in machines.values():
        assert machine.applied == expected


def test_new_leader_keeps_committed_entries():
    """Verify that new leader keeps committed entries."""
    clock, network, nodes, machines = cluster()
    elect_leader(clock, nodes)
    assert nodes["n0"].propose({"msg_id": "m1"}) is not None
    nodes["n0"].send_heartbeats()

    network.unregister("n0")
    clock.advance(1.0)
    nodes["n2"].tick()
    assert nodes["n2"].role is Role.LEADER
    assert nodes["n2"].propose({"msg_id": "m2"}) is not None
    nodes["n2"].send_heartbeats()

    assert machines["n2"].applied == [{"msg_id": "m1"}, {"msg_id": "m2"}]
    assert machines["n3"].applied == [{"msg_id": "m1"}, {"msg_id": "m2"}]


def test_duplicate_command_is_deduplicated_by_fsm():
    """Verify that duplicate command is deduplicated by fsm."""
    clock, _, nodes, machines = cluster(apply_factory=CalendarFSM)
    elect_leader(clock, nodes)

    first = nodes["n0"].propose(request_command("01J00000000000000000000002"))
    second = nodes["n0"].propose(request_command("01J00000000000000000000002"))

    assert first["deduplicated"] is False
    assert second["deduplicated"] is True
    assert nodes["n0"].last_applied == 2
    assert machines["n0"].applied_index == 1


def test_status_includes_last_applied():
    """Verify that status includes last applied."""
    clock, _, nodes, _ = cluster()
    elect_leader(clock, nodes)
    nodes["n0"].propose({"msg_id": "m1"})
    assert nodes["n0"].status()["last_applied"] == 1


def test_malformed_sequence_cannot_wedge_the_committed_log():
    """Verify that malformed sequence cannot wedge the committed log."""
    clock, _, nodes, machines = cluster(apply_factory=CalendarState)
    elect_leader(clock, nodes)

    poisoned = request_command("01J00000000000000000000061")
    poisoned["sequence"] = float("inf")
    rejected = nodes["n0"].propose(poisoned)

    assert rejected["code"] == 422
    assert nodes["n0"].commit_index == 1
    assert nodes["n0"].last_applied == 1

    applied = nodes["n0"].propose(request_command("01J00000000000000000000062"))
    assert applied["code"] == 200
    assert nodes["n0"].last_applied == 2
    assert machines["n0"].fsm.events

    nodes["n0"].send_heartbeats()
    for node_id, node in nodes.items():
        assert node.last_applied == 2
        assert machines[node_id].fsm.events
