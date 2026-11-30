"""Tests outbox behavior and its edge cases."""
import pytest

from client.outbox import Outbox, OutboxDeliveryError


def command(msg_id="01J00000000000000000000000"):
    """Build a client command with the required protocol fields."""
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
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Reunión"},
    }


def test_outbox_retries_same_complete_command_after_a_disconnect(tmp_path):
    """Verify that outbox retries same complete command after a disconnect."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    pending = command()
    outbox.enqueue(pending)

    def disconnected(_command):
        """Simulate a server connection failure during command delivery."""
        raise TimeoutError("server unavailable")

    with pytest.raises(TimeoutError, match="server unavailable"):
        outbox.send_pending(disconnected)
    assert outbox.pending()[0] == {
        "msg_id": pending["msg_id"],
        "uid": pending["uid"],
        "sequence": pending["sequence"],
        "command": pending,
        "attempts": 1,
    }

    sent = []
    assert outbox.send_pending(
        lambda value: sent.append(value)
        or {"code": 200, "deduplicated": False}
    ) == 1
    assert sent == [pending]
    assert outbox.pending() == []
    outbox.close()


def test_outbox_rejects_reuse_of_a_msg_id_for_different_content(tmp_path):
    """Verify that outbox rejects reuse of a msg id for different content."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    outbox.enqueue(command())

    altered = command()
    altered["payload"] = {"title": "Otro contenido"}
    with pytest.raises(ValueError, match="already used"):
        outbox.enqueue(altered)
    outbox.close()


def test_conflicting_command_is_kept_for_explicit_reconciliation(tmp_path):
    """Verify that conflicting command is kept for explicit reconciliation."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    pending = command()
    outbox.enqueue(pending)
    response = {"code": 409, "result": {"reason": "sequence_gap"}}

    with pytest.raises(OutboxDeliveryError):
        outbox.send_pending(lambda _command: response)

    assert outbox.pending() == []
    assert outbox.conflicts()[0] == {
        "msg_id": pending["msg_id"],
        "uid": pending["uid"],
        "sequence": pending["sequence"],
        "command": pending,
        "attempts": 1,
        "error": {"command_error": response},
    }
    outbox.close()


def test_reconcile_persists_entries_and_advances_over_filtered_records(tmp_path):
    """Verify that reconcile persists entries and advances over filtered records."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    first = {"index": 2, "command": {"type": "REQUEST"}}
    second = {"index": 3, "command": {"type": "REPLY"}}

    assert outbox.reconcile([first], next_cursor=2) == 2
    assert outbox.reconcile([second], next_cursor=4) == 4
    assert outbox.cursor() == 4
    outbox.close()


def test_reconcile_is_idempotent_for_a_replayed_page(tmp_path):
    """Verify that reconcile is idempotent for a replayed page."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    entry = {"index": 1, "command": {"type": "REQUEST"}}

    assert outbox.reconcile([entry], next_cursor=2) == 2
    assert outbox.reconcile([entry], next_cursor=2) == 2
    outbox.close()


def test_reconcile_rolls_back_entry_when_cursor_is_invalid(tmp_path):
    """Verify that reconcile rolls back entry when cursor is invalid."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    entry = {"index": 2, "command": {"type": "REQUEST"}}

    with pytest.raises(ValueError, match="precedes returned entries"):
        outbox.reconcile([entry], next_cursor=1)

    assert outbox.cursor() == 0
    assert outbox.synced_snapshot() == {
        "events": {},
        "attendance": {},
        "applied_index": 0,
    }
    outbox.close()


def test_reconcile_replaces_local_projection_with_authorized_snapshot(tmp_path):
    """Verify that reconcile replaces local projection with authorized snapshot."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    private = {
        "uid": "alice:event-1",
        "visibility": "private",
        "state": "CONFIRMED",
    }
    public = {
        "uid": "bob:event-2",
        "visibility": "public",
        "state": "CONFIRMED",
    }

    outbox.reconcile(
        [],
        next_cursor=1,
        snapshot={
            "events": {private["uid"]: private},
            "attendance": {},
            "applied_index": 1,
        },
    )
    outbox.reconcile(
        [],
        next_cursor=2,
        snapshot={
            "events": {public["uid"]: public},
            "attendance": {},
            "applied_index": 2,
        },
    )

    assert outbox.synced_snapshot() == {
        "events": {public["uid"]: public},
        "attendance": {public["uid"]: {}},
        "applied_index": 2,
    }
    outbox.close()


def test_reconcile_rejects_noncontiguous_entries_without_server_cursor(tmp_path):
    """Verify that reconcile rejects noncontiguous entries without server cursor."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    with pytest.raises(ValueError, match="not contiguous"):
        outbox.reconcile([{"index": 2}])
    outbox.close()


def test_permanently_rejected_command_is_parked_and_later_commands_continue(tmp_path):
    """Verify that permanently rejected command is parked and later commands continue."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    rejected = command("01J00000000000000000000011")
    later = command("01J00000000000000000000012")
    later["uid"] = "alice:01J00000000000000000000002"
    outbox.enqueue(rejected)
    outbox.enqueue(later)
    response = {"code": 422, "result": {"reason": "invalid_event"}}

    def send(current):
        """Deliver the message to the target and return its response."""
        if current["msg_id"] == rejected["msg_id"]:
            return response
        return {"code": 200, "deduplicated": False}

    with pytest.raises(OutboxDeliveryError):
        outbox.send_pending(send)

    assert [item["msg_id"] for item in outbox.pending()] == [later["msg_id"]]
    assert outbox.rejected()[0]["msg_id"] == rejected["msg_id"]
    assert outbox.rejected()[0]["error"] == {"command_error": response}
    assert outbox.send_pending(send) == 1
    assert outbox.pending() == []
    outbox.close()


def test_retryable_status_keeps_the_command_pending(tmp_path):
    """Verify that retryable status keeps the command pending."""
    outbox = Outbox(str(tmp_path / "outbox.db"))
    pending = command()
    outbox.enqueue(pending)
    response = {"code": 503, "result": {"reason": "no leader"}}

    with pytest.raises(OutboxDeliveryError):
        outbox.send_pending(lambda _command: response)

    assert [item["msg_id"] for item in outbox.pending()] == [pending["msg_id"]]
    assert outbox.rejected() == []
    outbox.close()
