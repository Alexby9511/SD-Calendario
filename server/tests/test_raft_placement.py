"""Tests raft placement behavior and its edge cases."""
import pytest

from server.ray_app.raft_placement import (
    PLACEMENT_AUTO,
    PLACEMENT_OFF,
    PLACEMENT_STRICT,
    PlacementError,
    head_node_id,
    head_placement_key,
    parse_placement_key,
    placement_options,
    placement_target_alive,
    plan_node_placement,
    stable_worker_resources,
)


def node_info(
    node_id: str,
    alive: bool = True,
    head: bool = False,
    resources=None,
):
    """Build Ray node metadata for replica placement tests."""
    node_resources = dict(resources or {})
    if head:
        node_resources["node:__internal_head__"] = 1.0
    return {
        "NodeID": node_id,
        "Alive": alive,
        "Resources": node_resources,
    }


def test_strict_placement_uses_one_distinct_node_per_replica():
    """Verify that strict placement uses one distinct node per replica."""
    nodes = [
        node_info("head", head=True),
        node_info("worker-b"),
        node_info("worker-a"),
    ]

    assignments = plan_node_placement(
        ["n0", "n1", "n2"], PLACEMENT_STRICT, nodes
    )

    assert assignments == {
        "n0": "node:head",
        "n1": "node:worker-a",
        "n2": "node:worker-b",
    }
    assert len(set(assignments.values())) == 3


def test_placement_prefers_workers_when_there_are_enough():
    """Verify that placement prefers workers when there are enough."""
    nodes = [
        node_info("head", head=True),
        node_info("worker-b"),
        node_info("worker-a"),
    ]

    assignments = plan_node_placement(
        ["n0", "n1"], PLACEMENT_STRICT, nodes
    )

    assert set(assignments.values()) == {"node:worker-a", "node:worker-b"}
    assert "node:head" not in assignments.values()


def test_strict_placement_fails_without_enough_alive_nodes():
    """Verify that strict placement fails without enough alive nodes."""
    nodes = [node_info("worker-a"), node_info("worker-b", alive=False)]

    with pytest.raises(PlacementError, match="requires 3 alive Ray nodes"):
        plan_node_placement(
            ["n0", "n1", "n2"], PLACEMENT_STRICT, nodes
        )


def test_auto_placement_falls_back_when_nodes_are_insufficient():
    """Verify that auto placement falls back when nodes are insufficient."""
    nodes = [node_info("worker-a")]

    assert plan_node_placement(["n0", "n1"], PLACEMENT_AUTO, nodes) == {}


def test_off_placement_does_not_require_a_ray_cluster():
    """Verify that off placement does not require a ray cluster."""
    assert plan_node_placement(["n0", "n1"], PLACEMENT_OFF) == {}


def test_unknown_placement_mode_is_rejected():
    """Verify that unknown placement mode is rejected."""
    with pytest.raises(ValueError, match="unknown placement mode"):
        plan_node_placement(["n0"], "elsewhere", [])


def test_node_with_a_unique_resource_is_placed_by_resource():
    """Verify that node with a unique resource is placed by resource."""
    nodes = [
        node_info("worker-a", resources={"sdcal-node-1": 1.0}),
        node_info("worker-b", resources={"sdcal-node-2": 1.0}),
    ]

    assignments = plan_node_placement(["n0", "n1"], PLACEMENT_STRICT, nodes)

    assert assignments == {
        "n0": "resource:sdcal-node-1",
        "n1": "resource:sdcal-node-2",
    }
    assert placement_options("resource:sdcal-node-1") == {
        "resources": {"sdcal-node-1": 0.001}
    }


def test_replica_placement_stays_on_the_same_persistent_worker_after_restart():
    """Verify that replica placement stays on the same persistent worker after restart."""
    before_restart = [
        node_info("ray-a", resources={"sdcal-node-2": 1.0}),
        node_info("ray-z", resources={"sdcal-node-1": 1.0}),
    ]
    after_restart = [
        node_info("ray-a", resources={"sdcal-node-1": 1.0}),
        node_info("ray-z", resources={"sdcal-node-2": 1.0}),
    ]

    before = plan_node_placement(
        ["n0", "n1"], PLACEMENT_STRICT, before_restart
    )
    after = plan_node_placement(
        ["n0", "n1"], PLACEMENT_STRICT, after_restart
    )

    assert before == after == {
        "n0": "resource:sdcal-node-1",
        "n1": "resource:sdcal-node-2",
    }


def test_existing_database_locations_override_new_ray_node_order():
    """Verify that existing database locations override new ray node order."""
    nodes = [
        node_info("ray-a", resources={"sdcal-node-1": 1.0}),
        node_info("ray-z", resources={"sdcal-node-2": 1.0}),
    ]

    assignments = plan_node_placement(
        ["n0", "n1"],
        PLACEMENT_STRICT,
        nodes,
        existing_placements={
            "n0": "resource:sdcal-node-2",
            "n1": "resource:sdcal-node-1",
        },
    )

    assert assignments == {
        "n0": "resource:sdcal-node-2",
        "n1": "resource:sdcal-node-1",
    }


def test_existing_database_on_an_unselected_worker_keeps_its_placement():
    """Verify that existing database on an unselected worker keeps its placement."""
    nodes = [
        node_info("ray-a", resources={"sdcal-node-1": 1.0}),
        node_info("ray-b", resources={"sdcal-node-2": 1.0}),
        node_info("ray-c", resources={"sdcal-node-3": 1.0}),
    ]

    assignments = plan_node_placement(
        ["n0", "n1"],
        PLACEMENT_STRICT,
        nodes,
        existing_placements={"n0": "resource:sdcal-node-3"},
    )

    assert assignments == {
        "n0": "resource:sdcal-node-3",
        "n1": "resource:sdcal-node-1",
    }


def test_stable_worker_resources_excludes_the_head_and_sorts_names():
    """Verify that stable worker resources excludes the head and sorts names."""
    nodes = [
        node_info("worker-b", resources={"sdcal-node-2": 1.0}),
        node_info("head", head=True, resources={"sdcal-node-head": 1.0}),
        node_info("worker-a", resources={"sdcal-node-1": 1.0}),
    ]

    assert stable_worker_resources(nodes) == [
        "sdcal-node-1",
        "sdcal-node-2",
    ]


def test_shared_resource_falls_back_to_the_ray_node_id():
    """Verify that shared resource falls back to the ray node id."""
    nodes = [
        node_info("worker-a", resources={"sdcal-node-1": 1.0}),
        node_info("worker-b", resources={"sdcal-node-1": 1.0}),
    ]

    assignments = plan_node_placement(["n0", "n1"], PLACEMENT_STRICT, nodes)

    assert assignments == {
        "n0": "node:worker-a",
        "n1": "node:worker-b",
    }


def test_placement_target_alive_tracks_resources_and_node_ids():
    """Verify that placement target alive tracks resources and node ids."""
    nodes = [
        node_info("worker-a", resources={"sdcal-node-1": 1.0}),
        node_info("worker-b", alive=False),
    ]

    assert placement_target_alive("resource:sdcal-node-1", nodes) is True
    assert placement_target_alive("node:worker-b", nodes) is False
    assert placement_target_alive("node:worker-a", nodes) is True


def test_head_placement_key_prefers_the_head_resource():
    """Verify that head placement key prefers the head resource."""
    nodes = [
        node_info("worker-a", resources={"sdcal-node-1": 1.0}),
        node_info("head", head=True, resources={"sdcal-node-head": 1.0}),
    ]

    assert head_placement_key(nodes) == "resource:sdcal-node-head"
    assert head_node_id(nodes) == "head"


def test_placement_keys_are_parsed_and_validated():
    """Verify that placement keys are parsed and validated."""
    assert parse_placement_key("node:abc") == ("node", "abc")
    assert parse_placement_key("resource:sdcal-node-1") == (
        "resource",
        "sdcal-node-1",
    )
    with pytest.raises(ValueError, match="invalid placement key"):
        parse_placement_key("abc")
    with pytest.raises(ValueError, match="unknown placement kind"):
        parse_placement_key("cluster:abc")
