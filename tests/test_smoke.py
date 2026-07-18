from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from sqla_pool_doctor import (
    HoldTimeStats,
    OutstandingCheckout,
    PoolSnapshot,
    attach,
)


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


@pytest.mark.asyncio
async def test_hold_time_stats_recorded_after_checkin() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(engine, leak_threshold_seconds=999, poll_interval_seconds=999)

    async with engine.connect() as conn:
        await conn.execute(text("select 1"))
        await asyncio.sleep(0.05)

    snap = monitor.snapshot()
    assert isinstance(snap.hold_time, HoldTimeStats)
    assert snap.hold_time.count >= 1
    assert snap.hold_time.mean > 0.0
    assert snap.hold_time.max >= snap.hold_time.min
    assert snap.hold_time.p95 >= 0.0
    await engine.dispose()


@pytest.mark.asyncio
async def test_snapshot_shape_and_as_dict_is_json_serializable() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(engine, leak_threshold_seconds=999, poll_interval_seconds=999)

    conn = await engine.connect()
    try:
        await conn.execute(text("select 1"))
        snap = monitor.snapshot()
        assert isinstance(snap, PoolSnapshot)
        assert snap.outstanding_tracked == 1
        assert snap.peak_checked_out >= 1
        assert len(snap.outstanding) == 1
        assert isinstance(snap.outstanding[0], OutstandingCheckout)
        assert snap.outstanding[0].age_seconds >= 0.0

        d = snap.as_dict()
        # Must round-trip through JSON with no custom encoder.
        text_json = json.dumps(d)
        restored = json.loads(text_json)
        for key in (
            "pool_size",
            "checked_out",
            "overflow",
            "checked_in",
            "capacity",
            "outstanding_tracked",
            "peak_checked_out",
            "exhausted",
            "hold_time",
            "outstanding",
        ):
            assert key in restored
        assert "count" in restored["hold_time"]
        assert "p95" in restored["hold_time"]
    finally:
        await conn.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_slow_checkout_warns_at_checkin(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="sqla_pool_doctor")
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(engine, leak_threshold_seconds=0.1, poll_interval_seconds=999)

    async with engine.connect() as conn:
        await conn.execute(text("select 1"))
        await asyncio.sleep(0.2)
    # No monitor.report() call here: the warning must come from checkin itself.

    leak_warnings = [r for r in caplog.records if "potential connection leak" in r.message]
    assert leak_warnings, "expected a slow-checkout warning emitted at checkin"
    await engine.dispose()


@pytest.mark.asyncio
async def test_pool_exhaustion_warns_once_per_episode(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="sqla_pool_doctor")
    db = tmp_path / "exhaust.sqlite"
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db}", pool_size=1, max_overflow=0
    )
    monitor = attach(engine, leak_threshold_seconds=999, poll_interval_seconds=999)

    def count() -> int:
        return len([r for r in caplog.records if "pool exhausted" in r.message])

    # Sanity: capacity is size + max_overflow == 1.
    assert monitor.snapshot().capacity == 1

    conn1 = await engine.connect()
    await conn1.execute(text("select 1"))  # 1/1 checked out -> exhausted
    monitor.report()
    assert count() == 1, "exhaustion should warn on reaching capacity"

    monitor.report()  # still exhausted -> de-duped
    assert count() == 1, "exhaustion warning must not repeat within an episode"

    await conn1.close()  # recover
    monitor.report()
    assert count() == 1

    conn2 = await engine.connect()
    await conn2.execute(text("select 1"))  # new episode -> warn again
    monitor.report()
    assert count() == 2, "a fresh exhaustion episode should warn again"

    await conn2.close()
    await engine.dispose()


@pytest.mark.asyncio
async def test_on_leak_callback_invoked() -> None:
    captured: list[dict] = []
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    monitor = attach(
        engine,
        leak_threshold_seconds=0.1,
        poll_interval_seconds=999,
        on_leak=captured.append,
    )

    async with engine.connect() as conn:
        await conn.execute(text("select 1"))
        await asyncio.sleep(0.2)
    # Warning + callback fire at checkin.

    assert captured, "on_leak callback should have been invoked"
    info = captured[0]
    assert info["held_seconds"] >= 0.1
    assert info["threshold_seconds"] == 0.1
    assert "stack" in info
    await engine.dispose()


@pytest.mark.asyncio
async def test_on_leak_callback_exceptions_are_swallowed() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")

    def boom(info: dict) -> None:
        raise RuntimeError("callback blew up")

    monitor = attach(
        engine,
        leak_threshold_seconds=0.1,
        poll_interval_seconds=999,
        on_leak=boom,
    )

    # Should not raise despite the callback exploding.
    async with engine.connect() as conn:
        await conn.execute(text("select 1"))
        await asyncio.sleep(0.2)

    await engine.dispose()
