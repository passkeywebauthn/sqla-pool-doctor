from __future__ import annotations

import asyncio
import logging
import threading
import time
import traceback
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine

_logger = logging.getLogger("sqla_pool_doctor")


@dataclass
class _Checkout:
    started_at: float
    stack: str
    warned: bool = False


@dataclass
class Monitor:
    """Tracks checkouts on a SQLAlchemy engine's pool and reports leaks and stats.

    Use `attach(engine)` for the common case. Hold onto the returned `Monitor` if you
    want to call `start()` / `stop()` for periodic reports, or `report()` on demand.
    """

    leak_threshold_seconds: float = 30.0
    poll_interval_seconds: float = 5.0
    stack_depth: int = 15
    logger: logging.Logger = field(default_factory=lambda: _logger)

    _outstanding: dict[int, _Checkout] = field(default_factory=dict, init=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False)
    _pool: Any = field(default=None, init=False)
    _sync_engine: Engine | None = field(default=None, init=False)
    _task: asyncio.Task[None] | None = field(default=None, init=False)

    def attach(self, engine: AsyncEngine | Engine) -> "Monitor":
        sync_engine = engine.sync_engine if isinstance(engine, AsyncEngine) else engine
        self._sync_engine = sync_engine
        self._pool = sync_engine.pool

        @event.listens_for(sync_engine, "checkout")
        def _on_checkout(dbapi_conn, conn_record, conn_proxy):  # noqa: ANN001
            stack = "".join(traceback.format_stack(limit=self.stack_depth)[:-1])
            with self._lock:
                self._outstanding[id(dbapi_conn)] = _Checkout(
                    started_at=time.monotonic(),
                    stack=stack,
                )

        @event.listens_for(sync_engine, "checkin")
        def _on_checkin(dbapi_conn, conn_record):  # noqa: ANN001
            with self._lock:
                self._outstanding.pop(id(dbapi_conn), None)

        return self

    async def start(self) -> None:
        """Begin emitting periodic pool reports until `stop()` is called."""
        if self._task is not None:
            return
        self._task = asyncio.create_task(self._loop(), name="sqla-pool-doctor")

    async def stop(self) -> None:
        task = self._task
        if task is None:
            return
        self._task = None
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    async def _loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.poll_interval_seconds)
                self.report()
        except asyncio.CancelledError:
            raise

    def report(self) -> None:
        """Emit one stats line and a warning for any checkout past the leak threshold."""
        pool = self._pool
        if pool is None:
            return

        now = time.monotonic()
        with self._lock:
            outstanding = list(self._outstanding.items())

        stats = _pool_stats(pool)
        self.logger.info(
            "pool stats: size=%s checked_out=%s overflow=%s outstanding_tracked=%d",
            stats.get("size", "?"),
            stats.get("checked_out", "?"),
            stats.get("overflow", "?"),
            len(outstanding),
        )

        for cid, info in outstanding:
            held = now - info.started_at
            if held < self.leak_threshold_seconds or info.warned:
                continue
            info.warned = True
            self.logger.warning(
                "potential connection leak: held %.1fs (threshold %.1fs)\n%s",
                held,
                self.leak_threshold_seconds,
                info.stack.rstrip(),
            )


def _pool_stats(pool: Any) -> dict[str, Any]:
    stats: dict[str, Any] = {}
    for name in ("size", "checkedout", "overflow", "checkedin"):
        fn = getattr(pool, name, None)
        if callable(fn):
            try:
                stats[name.replace("checkedout", "checked_out").replace("checkedin", "checked_in")] = fn()
            except Exception:
                pass
    return stats


def attach(
    engine: AsyncEngine | Engine,
    *,
    leak_threshold_seconds: float = 30.0,
    poll_interval_seconds: float = 5.0,
    stack_depth: int = 15,
    logger: logging.Logger | None = None,
) -> Monitor:
    """Attach a `Monitor` to `engine`. Returns it so the caller can start/stop it.

    Event listeners are wired up immediately; periodic reports do not start until you
    call `await monitor.start()`. Use `monitor.report()` for one-shot diagnosis.
    """
    monitor = Monitor(
        leak_threshold_seconds=leak_threshold_seconds,
        poll_interval_seconds=poll_interval_seconds,
        stack_depth=stack_depth,
        logger=logger or _logger,
    )
    monitor.attach(engine)
    return monitor
