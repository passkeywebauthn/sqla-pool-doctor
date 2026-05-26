from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import tempfile
from pathlib import Path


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

    args = parser.parse_args(argv)
    if args.cmd == "demo":
        return _run_demo(args.duration)

    parser.print_help()
    return 0


def _run_demo(duration: float) -> int:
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

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    asyncio.run(_demo_async(duration))
    return 0


async def _demo_async(duration: float) -> None:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from . import attach

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "demo.sqlite"
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{db_path}",
            pool_size=2,
            max_overflow=0,
        )
        monitor = attach(engine, leak_threshold_seconds=2.0, poll_interval_seconds=1.5)
        await monitor.start()

        print(">>> leaking one connection (acquired and never closed)...")
        leaked = await engine.connect()
        await leaked.execute(text("select 1"))

        print(">>> doing normal work alongside the leak...")
        for _ in range(3):
            async with engine.connect() as conn:
                await conn.execute(text("select 1"))

        print(f">>> waiting {duration:.0f}s for the leak detector to fire...")
        await asyncio.sleep(duration)

        await monitor.stop()
        await leaked.close()
        await engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
