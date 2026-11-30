"""Tests state behavior and its edge cases."""
from server.ray_app.state import CalendarState


def command(**overrides):
    """Build a state-machine command with the required envelope fields."""
    data = {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": "01J00000000000000000000000",
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000001",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Diseño"},
    }
    data.update(overrides)
    return data


def test_malformed_commands_are_rejected_without_raising():
    """Verify that malformed commands are rejected without raising."""
    state = CalendarState()

    result = state.apply(command(sequence=float("inf")))

    assert result["code"] == 422
    assert result["applied_index"] == 0
    assert state.fsm.applied_index == 0


def test_the_state_machine_keeps_working_after_a_rejected_command():
    """Verify that the state machine keeps working after a rejected command."""
    state = CalendarState()
    state.apply(command(sequence=float("inf")))

    result = state.apply(command(msg_id="01J00000000000000000000002"))

    assert result["code"] == 200
    assert state.fsm.applied_index == 1


def test_the_adapter_never_propagates_unexpected_exceptions(monkeypatch):
    """Verify that the adapter never propagates unexpected exceptions."""
    state = CalendarState()

    def boom(_command):
        """Raise an unexpected exception to test adapter error handling."""
        raise RuntimeError("boom")

    monkeypatch.setattr(state.fsm, "apply", boom)
    result = state.apply(command())

    assert result["code"] == 422
    assert result["result"]["reason"] == "RuntimeError"
