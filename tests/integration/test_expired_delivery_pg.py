"""A delivery whose body expired unread must not block the ones behind it."""

from __future__ import annotations

import secrets
from uuid import uuid4

from sqlalchemy import create_engine, text
from test_agent_loop import T22Database, t22_database  # noqa: F401
from test_wake_worker_pg import (
    APP_ID,
    WORKER_ROLE,
    _delivery_is_pending,
    _seed_delivery,
    _seed_wake,
)

from continuum_api.runtime.wake_worker_store import PostgresWakeWorkerStore


def test_expired_delivery_does_not_block_newer_deliveries(
    t22_database: T22Database,  # noqa: F811
) -> None:
    database = t22_database
    password = secrets.token_urlsafe(32)
    expired, current = uuid4(), uuid4()
    wake_id, attempt_id = uuid4(), uuid4()
    _seed_delivery(database, expired, "push", {"old": True})
    _seed_delivery(database, current, "push", {"old": False})
    _seed_wake(database, uuid4(), wake_id, attempt_id, 7)
    with database.admin_engine.begin() as connection:
        connection.exec_driver_sql(f"ALTER ROLE {WORKER_ROLE} PASSWORD '{password}'")
        connection.execute(
            text(
                "UPDATE webhook_private.github_delivery_inbox "
                "SET received_at=clock_timestamp()-interval '73 hours' WHERE delivery_id=:delivery"
            ),
            {"delivery": expired},
        )
    with database.runtime_engine.begin() as connection:
        scrubbed = connection.execute(
            text("SELECT runtime_private.retention_scrub_webhook_bodies(100)")
        ).scalar_one()
    assert scrubbed == 1

    worker_engine = create_engine(
        database.runtime_url.set(username=WORKER_ROLE, password=password), hide_parameters=True
    )
    try:
        store = PostgresWakeWorkerStore(worker_engine, github_app_id=APP_ID)
        lease = store.claim(wake_id, attempt_id, 7)
        assert lease is not None
        work = store.next_inbox(lease)
        assert work is not None and work.delivery_id == current
        assert store.complete_inbox(lease, current, "inert")
        assert store.next_inbox(lease) is None
        assert not _delivery_is_pending(database, expired)
        assert store.finish(lease, complete=True)
    finally:
        worker_engine.dispose()
