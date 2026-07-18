from __future__ import annotations

import asyncio
import logging
import math
import threading
import time
import traceback
from collections import deque
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Deque

from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine

_logger = logging.getLogger("sqla_pool_doctor")

# How many recent hold-time samples to keep for percentile estimation.
_SAMPLE_WINDOW = 2048

LeakCallback = Callable[[dict[str, Any]], None]


@dataclass
class _Checkout:
    started_at: float
    stack: str
    warned: bool = False


@dataclass
class HoldTimeStats:
    """Running statistics for how long connections stay checked out (seconds)."""

    count: int = 0
    min: float = 0.0
    max: float = 0.0
    mean: float = 0.0
    p95: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class OutstandingCheckout:
    """A checkout that is currently held, with how long it has been held."""

    age_seconds: float
    stack: str

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PoolSnapshot:
    """A point-in-time, JSON-serializable view of the pool. Ideal for `/healthz`."""

    pool_size: int | None
    checked_out: int | None
    overflow: int | None
    checked_in: int | None
    capacity: int | None
    outstanding_tracked: int
    peak_checked_out: int
    exhausted: bool
    hold_time: HoldTimeStats
    outstanding: list[OutstandingCheckout] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Monitor:
    """Tracks checkouts on a SQLAlchemy engine's pool and reports leaks and stats.

    Use `attach(engine)` for the common case. Hold onto the returned `Monitor` if you
    want to call `start()` / `stop()` for periodic reports, `report()` on demand, or
    `snapshot()` to feed a `/healthz` endpoint.
    """

    leak_threshold_seconds: float = 30.0
    poll_interval_seconds: float = 5.0
    stack_depth: int = 15
    logger: logging.Logger = field(default_factory=lambda: _logger)
    on_leak: LeakCallback | None = None

    _outstanding: dict[int, _Checkout] = field(default_factory=dict, init=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False)
    _pool: Any = field(default=None, init=False)
    _sync_engine: Engine | None = field(default=None, init=False)
    _task: asyncio.Task[None] | None = field(default=None, init=False)

    # Peak concurrent checkouts observed (tracked count).
    _peak_checked_out: int = field(default=0, init=False)
    # Whether we are currently inside an exhaustion episode (for warn de-dupe).
    _exhausted: bool = field(default=False, init=False)

    # Running hold-time accumulators (all guarded by `_lock`).
    _hold_count: int = field(default=0, init=False)
    _hold_min: float = field(default=math.inf, init=False)
    _hold_max: float = field(default=0.0, init=False)
    _hold_sum: float = field(default=0.0, init=False)
    _hold_samples: Deque[float] = field(
        default_factory=lambda: deque(maxlen=_SAMPLE_WINDOW), init=False
    )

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
                if len(self._outstanding) > self._peak_checked_out:
                    self._peak_checked_out = len(self._outstanding)
            self._maybe_warn_exhaustion()

        @event.listens_for(sync_engine, "checkin")
        def _on_checkin(dbapi_conn, conn_record):  # noqa: ANN001
            now = time.monotonic()
            with self._lock:
                info = self._outstanding.pop(id(dbapi_conn), None)
                if info is not None:
                    held = now - info.started_at
                    self._record_hold_locked(held)
                    already_warned = info.warned
            if info is not None and not already_warned and held >= self.leak_threshold_seconds:
                # Warn immediately at checkin, rather than waiting for the next poll.
                self._emit_leak(id(dbapi_conn), held, info.stack)
            self._maybe_warn_exhaustion()

        return self

    # -- lifecycle ---------------------------------------------------------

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

    # -- reporting ---------------------------------------------------------

    def report(self) -> None:
        """Emit one stats line and a warning for any checkout past the leak threshold."""
        pool = self._pool
        if pool is None:
            return

        now = time.monotonic()
        with self._lock:
            outstanding = list(self._outstanding.items())

        stats = _pool_stats(pool)
        capacity = _pool_capacity(pool)
        self.logger.info(
            "pool stats: size=%s checked_out=%s overflow=%s capacity=%s "
            "peak=%d outstanding_tracked=%d",
            stats.get("size", "?"),
            stats.get("checked_out", "?"),
            stats.get("overflow", "?"),
            capacity if capacity is not None else "?",
            self._peak_checked_out,
            len(outstanding),
        )

        self._maybe_warn_exhaustion()

        for cid, info in outstanding:
            held = now - info.started_at
            if held < self.leak_threshold_seconds or info.warned:
                continue
            with self._lock:
                # Re-check under lock; the checkout may have been checked in
                # (and warned) between the copy above and now.
                live = self._outstanding.get(cid)
                if live is None or live.warned:
                    continue
                live.warned = True
                stack = live.stack
            self._emit_leak(cid, held, stack)

    def snapshot(self) -> PoolSnapshot:
        """Return a JSON-serializable snapshot of the pool. Great for `/healthz`."""
        pool = self._pool
        now = time.monotonic()

        with self._lock:
            outstanding = [
                OutstandingCheckout(age_seconds=now - info.started_at, stack=info.stack)
                for info in self._outstanding.values()
            ]
            outstanding_tracked = len(self._outstanding)
            peak = self._peak_checked_out
            exhausted = self._exhausted
            hold = self._hold_stats_locked()

        outstanding.sort(key=lambda c: c.age_seconds, reverse=True)

        stats = _pool_stats(pool) if pool is not None else {}
        return PoolSnapshot(
            pool_size=stats.get("size"),
            checked_out=stats.get("checked_out"),
            overflow=stats.get("overflow"),
            checked_in=stats.get("checked_in"),
            capacity=_pool_capacity(pool) if pool is not None else None,
            outstanding_tracked=outstanding_tracked,
            peak_checked_out=peak,
            exhausted=exhausted,
            hold_time=hold,
            outstanding=outstanding,
        )

    # -- internals ---------------------------------------------------------

    def _record_hold_locked(self, held: float) -> None:
        """Fold a hold-time sample into the running stats. Caller holds `_lock`."""
        self._hold_count += 1
        self._hold_sum += held
        if held < self._hold_min:
            self._hold_min = held
        if held > self._hold_max:
            self._hold_max = held
        self._hold_samples.append(held)

    def _hold_stats_locked(self) -> HoldTimeStats:
        """Build a HoldTimeStats from the accumulators. Caller holds `_lock`."""
        if self._hold_count == 0:
            return HoldTimeStats()
        return HoldTimeStats(
            count=self._hold_count,
            min=self._hold_min,
            max=self._hold_max,
            mean=self._hold_sum / self._hold_count,
            p95=_percentile(sorted(self._hold_samples), 0.95),
        )

    def _emit_leak(self, conn_id: int, held: float, stack: str) -> None:
        """Log a leak warning and invoke the optional callback (safely)."""
        self.logger.warning(
            "potential connection leak: held %.1fs (threshold %.1fs)\n%s",
            held,
            self.leak_threshold_seconds,
            stack.rstrip(),
        )
        if self.on_leak is None:
            return
        info = {
            "conn_id": conn_id,
            "held_seconds": held,
            "threshold_seconds": self.leak_threshold_seconds,
            "stack": stack,
        }
        try:
            self.on_leak(info)
        except Exception:  # noqa: BLE001 - never let a callback break monitoring
            self.logger.exception("on_leak callback raised")

    def _maybe_warn_exhaustion(self) -> None:
        """Warn once when the pool hits capacity; reset when it recovers."""
        pool = self._pool
        if pool is None:
            return
        capacity = _pool_capacity(pool)
        checked_out = _pool_stats(pool).get("checked_out")
        if capacity is None or checked_out is None:
            return

        warn = False
        with self._lock:
            if checked_out >= capacity:
                if not self._exhausted:
                    self._exhausted = True
                    warn = True
            else:
                self._exhausted = False

        if warn:
            self.logger.warning(
                "pool exhausted: checked_out=%s reached capacity=%s "
                "(size + max_overflow); further checkouts will block",
                checked_out,
                capacity,
            )


def _pool_stats(pool: Any) -> dict[str, Any]:
    stats: dict[str, Any] = {}
    for name in ("size", "checkedout", "overflow", "checkedin"):
        fn = getattr(pool, name, None)
        if callable(fn):
            try:
                key = name.replace("checkedout", "checked_out").replace(
                    "checkedin", "checked_in"
                )
                stats[key] = fn()
            except Exception:
                pass
    return stats


def _pool_capacity(pool: Any) -> int | None:
    """Total connections the pool can hand out: size + max_overflow.

    Returns None for pools that don't report both (e.g. StaticPool) or that allow
    unbounded overflow (max_overflow < 0).
    """
    size_fn = getattr(pool, "size", None)
    if not callable(size_fn):
        return None
    try:
        size = int(size_fn())
    except Exception:
        return None
    max_overflow = getattr(pool, "_max_overflow", None)
    if max_overflow is None:
        return None
    try:
        max_overflow = int(max_overflow)
    except Exception:
        return None
    if max_overflow < 0:
        return None
    return size + max_overflow


def _percentile(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    idx = q * (len(sorted_vals) - 1)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return sorted_vals[int(idx)]
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def attach(
    engine: AsyncEngine | Engine,
    *,
    leak_threshold_seconds: float = 30.0,
    poll_interval_seconds: float = 5.0,
    stack_depth: int = 15,
    logger: logging.Logger | None = None,
    on_leak: LeakCallback | None = None,
) -> Monitor:
    """Attach a `Monitor` to `engine`. Returns it so the caller can start/stop it.

    Event listeners are wired up immediately; periodic reports do not start until you
    call `await monitor.start()`. Use `monitor.report()` for one-shot diagnosis or
    `monitor.snapshot()` for a JSON-serializable health view.

    Pass `on_leak` to receive a callback (with a leak-info dict) whenever a leak is
    detected, in addition to the log warning. Callback exceptions are swallowed and
    logged, so a bad callback can never break monitoring.
    """
    monitor = Monitor(
        leak_threshold_seconds=leak_threshold_seconds,
        poll_interval_seconds=poll_interval_seconds,
        stack_depth=stack_depth,
        logger=logger or _logger,
        on_leak=on_leak,
    )
    monitor.attach(engine)
    return monitor
