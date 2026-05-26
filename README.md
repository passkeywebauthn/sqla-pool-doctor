# sqla-pool-doctor

Diagnose SQLAlchemy 2.0 async connection-pool problems with one line of code.

`sqla-pool-doctor` attaches to any `AsyncEngine` (or sync `Engine`) and tells you
when connections are leaking, when the pool is exhausted, and where in your code
the offending checkout happened — with full stack traces.

```python
from sqlalchemy.ext.asyncio import create_async_engine
from sqla_pool_doctor import attach

engine = create_async_engine("postgresql+asyncpg://...")
monitor = attach(engine, leak_threshold_seconds=10)
await monitor.start()  # emit pool stats every 5s and warn on leaks
```

That's it. The next time a request handler forgets to release a connection,
you'll see:

```
WARNING sqla_pool_doctor: potential connection leak: held 12.3s (threshold 10.0s)
  File "app/handlers.py", line 47, in get_user
    conn = await engine.connect()
  File "app/handlers.py", line 51, in get_user
    return await _fetch(conn, user_id)
```

## Install

Not yet on PyPI — install directly from GitHub:

```bash
pip install git+https://github.com/async-workflows/sqla-pool-doctor.git
```

Pin to a specific commit or tag for reproducibility:

```bash
pip install "git+https://github.com/async-workflows/sqla-pool-doctor.git@main"
```

## Try the demo

The package ships with a self-contained demo that intentionally leaks a
connection so you can see the output before integrating it:

```bash
pip install "sqla-pool-doctor[demo] @ git+https://github.com/async-workflows/sqla-pool-doctor.git"
sqla-pool-doctor demo
```

## Usage

### Drop-in, fire-and-forget

```python
from sqla_pool_doctor import attach

monitor = attach(engine)
await monitor.start()
```

Pass a custom logger or thresholds:

```python
import logging

monitor = attach(
    engine,
    leak_threshold_seconds=5.0,
    poll_interval_seconds=2.0,
    logger=logging.getLogger("myapp.db"),
)
```

### One-shot diagnosis

If you don't want a background task, call `report()` whenever you want a
snapshot — for example, from a `/healthz` endpoint:

```python
monitor = attach(engine)

@app.get("/_internal/pool")
def pool_status():
    monitor.report()
    return {"ok": True}
```

### FastAPI lifespan

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from sqla_pool_doctor import attach

@asynccontextmanager
async def lifespan(app: FastAPI):
    monitor = attach(app.state.engine, leak_threshold_seconds=10)
    await monitor.start()
    try:
        yield
    finally:
        await monitor.stop()

app = FastAPI(lifespan=lifespan)
```

## What it tracks

| Signal               | When you'll see it                                                |
| -------------------- | ----------------------------------------------------------------- |
| `pool stats`         | Every `poll_interval_seconds` once `start()` has been called.     |
| `connection leak`    | A checkout has been held longer than `leak_threshold_seconds`.    |
| Stack trace          | Captured at checkout time, so you can see exactly where it began. |

Stats come from the engine's own pool: `size()`, `checkedout()`, `overflow()`,
`checkedin()` — whichever the pool implementation exposes.

## Compatible with

- SQLAlchemy 2.0+
- Any async driver: `asyncpg`, `aiosqlite`, `aiomysql`, `asyncmy`, `aioodbc`
- Any pool class that fires `checkout` / `checkin` events (the default
  `QueuePool` / `AsyncAdaptedQueuePool`, `StaticPool`, `SingletonThreadPool`)
- Sync `Engine` too — just `attach(engine)` works

## Why this exists

Connection leaks and pool exhaustion are some of the hardest-to-debug
production problems in async Python services. The pool runs out, requests pile
up, and the stack trace points at code that's just *waiting for a connection*
— not at the handler that forgot to release one.

`sqla-pool-doctor` records the stack at checkout, so when a leak warning
fires, you see the *real* origin.

For deeper coverage of the underlying mechanics — pool sizing, overflow
behaviour, leak patterns, and how to recover gracefully — see the companion
guides at **[async-workflows.com](https://async-workflows.com)**:

- [Configuring async engines and connection pools](https://async-workflows.com/async-engines-dialects-and-connection-pooling/configuring-async-engines-and-connection-pools)
- [Handling connection leaks and pool exhaustion](https://async-workflows.com/async-engines-dialects-and-connection-pooling/handling-connection-leaks-and-pool-exhaustion)
- [Choosing between asyncpg and psycopg async drivers](https://async-workflows.com/async-engines-dialects-and-connection-pooling/choosing-between-asyncpg-and-psycopg-async-drivers)

## License

MIT
