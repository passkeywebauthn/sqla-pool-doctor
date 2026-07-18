from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import tempfile
from pathlib import Path
from typing import Any


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="sqla-pool-doctor",
        description="Diagnose SQLAlchemy 2.0 async connection-pool problems.",
    )
    subs = parser.add_subparsers(dest="cmd")
    demo = subs.add_parser(
        "demo",
        help="Run a self-contained demo that intentionally leaks a connection.",
    )
    demo.add_argument(
        "--duration",
        type=float,
        default=8.0,
        help="How long to run before disposing (seconds, default 8).",
    )
    demo.add_argument(
        "--panel",
        action="store_true",
        help="Render a live-updating snapshot table (requires the [panel] extra).",
    )

    args = parser.parse_args(argv)
    if args.cmd == "demo":
        return _run_demo(args.duration, args.panel)

    parser.print_help()
    return 0


def _run_demo(duration: float, panel: bool) -> int:
    try:
        import aiosqlite  # noqa: F401
    except ImportError:
        print(
            "demo requires aiosqlite. Install with: "
            'pip install "sqla-pool-doctor[demo] @ '
            'git+https://github.com/async-workflows/sqla-pool-doctor.git"',
            file=sys.stderr,
        )
        return 2

    use_panel = False
    if panel:
        try:
            import rich  # noqa: F401

            use_panel = True
        except ImportError:
            print(
                "--panel needs the 'rich' library; falling back to text output. "
                "Install it with: "
                'pip install "sqla-pool-doctor[panel] @ '
                'git+https://github.com/async-workflows/sqla-pool-doctor.git"',
                file=sys.stderr,
            )

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        # Keep logs on stderr so the rich panel (stdout) stays readable.
        stream=sys.stderr,
    )
    asyncio.run(_demo_async(duration, use_panel))
    return 0


async def _demo_async(duration: float, use_panel: bool) -> None:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from . import attach

    with tempfile.TemporaryDirectory() as tmp:
        # A file-backed SQLite DB gives us a real QueuePool (with size/overflow),
        # so pool-exhaustion detection has something to report.
        db_path = Path(tmp) / "demo.sqlite"
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{db_path}",
            pool_size=2,
            max_overflow=0,
        )
        monitor = attach(
            engine,
            leak_threshold_seconds=2.0,
            poll_interval_seconds=1.5,
            on_leak=lambda info: print(
                f">>> on_leak callback fired: held {info['held_seconds']:.1f}s"
            ),
        )
        await monitor.start()

        print(">>> leaking one connection (acquired and never closed)...")
        leaked = await engine.connect()
        await leaked.execute(text("select 1"))

        print(">>> saturating the pool to capacity to trigger an exhaustion warning...")
        async with engine.connect() as busy:
            await busy.execute(text("select 1"))  # now 2/2 checked out -> exhausted

        print(">>> doing normal work alongside the leak...")
        for _ in range(3):
            async with engine.connect() as conn:
                await conn.execute(text("select 1"))

        print(f">>> waiting {duration:.0f}s for the leak detector to fire...")
        if use_panel:
            await _run_panel(monitor, duration)
        else:
            await asyncio.sleep(duration)

        await monitor.stop()
        await leaked.close()
        await engine.dispose()


async def _run_panel(monitor: Any, duration: float) -> None:
    from rich.live import Live

    loop = asyncio.get_running_loop()
    deadline = loop.time() + duration
    with Live(_render_table(monitor), refresh_per_second=4, transient=False) as live:
        while loop.time() < deadline:
            await asyncio.sleep(0.25)
            live.update(_render_table(monitor))


def _render_table(monitor: Any) -> Any:
    from rich.table import Table

    snap = monitor.snapshot()
    table = Table(title="sqla-pool-doctor — live pool snapshot")
    table.add_column("metric", style="cyan", no_wrap=True)
    table.add_column("value", style="magenta")

    def show(v: Any) -> str:
        return "?" if v is None else str(v)

    ht = snap.hold_time
    rows = [
        ("pool_size", show(snap.pool_size)),
        ("checked_out", show(snap.checked_out)),
        ("overflow", show(snap.overflow)),
        ("checked_in", show(snap.checked_in)),
        ("capacity", show(snap.capacity)),
        ("outstanding_tracked", show(snap.outstanding_tracked)),
        ("peak_checked_out", show(snap.peak_checked_out)),
        ("exhausted", "YES" if snap.exhausted else "no"),
        ("hold count", show(ht.count)),
        ("hold mean (s)", f"{ht.mean:.3f}"),
        ("hold p95 (s)", f"{ht.p95:.3f}"),
        ("hold max (s)", f"{ht.max:.3f}"),
    ]
    for name, value in rows:
        table.add_row(name, value)

    if snap.outstanding:
        oldest = snap.outstanding[0]
        table.add_row("oldest outstanding (s)", f"{oldest.age_seconds:.1f}")
    return table


if __name__ == "__main__":
    raise SystemExit(main())
