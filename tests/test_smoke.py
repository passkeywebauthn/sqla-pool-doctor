from __future__ import annotations

import asyncio
import logging

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from sqla_pool_doctor import attach


@pytest.mark.asyncio
async def test_attach_tracks_checkouts_and_releases() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(engine, leak_threshold_seconds=999, poll_interval_seconds=999)

    async with engine.connect() as conn:
        await conn.execute(text("select 1"))
        assert len(monitor._outstanding) == 1

    assert monitor._outstanding == {}
    await engine.dispose()


@pytest.mark.asyncio
async def test_leak_warning_fires_when_threshold_exceeded(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="sqla_pool_doctor")
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(engine, leak_threshold_seconds=0.1, poll_interval_seconds=999)

    conn = await engine.connect()
    try:
        await conn.execute(text("select 1"))
        await asyncio.sleep(0.2)
        monitor.report()
    finally:
        await conn.close()
        await engine.dispose()

    leak_warnings = [r for r in caplog.records if "potential connection leak" in r.message]
    assert leak_warnings, "expected a leak warning after threshold elapsed"


@pytest.mark.asyncio
async def test_start_stop_are_idempotent() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(engine, poll_interval_seconds=0.05)

    await monitor.start()
    await monitor.start()
    await asyncio.sleep(0.1)
    await monitor.stop()
    await monitor.stop()
    await engine.dispose()
