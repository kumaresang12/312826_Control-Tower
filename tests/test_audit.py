from datetime import datetime, timedelta

from reinvention_ai_control_tower.core.audit import AuditLogger
from reinvention_ai_control_tower.models.types import AuditAction


def test_log_and_count():
    logger = AuditLogger()
    event = logger.log(
        action=AuditAction.ACCESS,
        actor="alice",
        resource="res-1",
        resource_type="document",
        details={"ip": "127.0.0.1"},
        outcome="success",
    )

    assert event.action == AuditAction.ACCESS
    assert event.actor == "alice"
    assert logger.count() == 1


def test_log_helper_methods():
    logger = AuditLogger()

    e1 = logger.log_access("alice", "res-a", "doc")
    e2 = logger.log_create("bob", "res-b", "doc")
    e3 = logger.log_update("alice", "res-c", "doc", changes={"name": ["old", "new"]})
    e4 = logger.log_delete("bob", "res-d", "doc", details={"reason": "cleanup"})

    assert e1.action == AuditAction.ACCESS
    assert e2.action == AuditAction.CREATE
    assert e3.action == AuditAction.UPDATE
    assert e3.details == {"changes": {"name": ["old", "new"]}}
    assert e4.action == AuditAction.DELETE
    assert logger.count() == 4


def test_query_filters_and_limit_sorting():
    logger = AuditLogger()
    now = datetime.utcnow()

    e1 = logger.log(AuditAction.ACCESS, "alice", "r1", "doc")
    e2 = logger.log(AuditAction.UPDATE, "bob", "r2", "image")
    e3 = logger.log(AuditAction.CREATE, "alice", "r3", "doc")

    logger._events[0].timestamp = now - timedelta(minutes=3)
    logger._events[1].timestamp = now - timedelta(minutes=2)
    logger._events[2].timestamp = now - timedelta(minutes=1)

    by_actor = logger.query(actor="alice")
    assert [e.id for e in by_actor] == [e3.id, e1.id]

    by_resource_type = logger.query(resource_type="image")
    assert [e.id for e in by_resource_type] == [e2.id]

    by_action = logger.query(action=AuditAction.UPDATE)
    assert [e.id for e in by_action] == [e2.id]

    by_range = logger.query(
        start_time=now - timedelta(minutes=2, seconds=30),
        end_time=now - timedelta(seconds=30),
    )
    assert [e.id for e in by_range] == [e3.id, e2.id]

    limited = logger.query(limit=2)
    assert len(limited) == 2
    assert [e.id for e in limited] == [e3.id, e2.id]


def test_get_event_found_and_not_found():
    logger = AuditLogger()
    event = logger.log(AuditAction.ACCESS, "alice", "r1", "doc")

    assert logger.get_event(event.id) is not None
    assert logger.get_event("missing-id") is None