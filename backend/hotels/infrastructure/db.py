"""PostgreSQL connection pool (psycopg 3)."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import psycopg
from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

from ..config import settings

type Connection = AsyncConnection[DictRow]

_pool: AsyncConnectionPool[Connection] | None = None


async def open_pool(size: int | None = None) -> None:
    """Do not wait for the database: /health must answer even when it is down."""
    global _pool
    options = (
        f"-c statement_timeout={settings.statement_timeout_ms} -c idle_in_transaction_session_timeout=30000"
    )
    _pool = AsyncConnectionPool(
        settings.database_url,
        min_size=1,
        max_size=size or settings.pool_size,
        timeout=settings.pool_timeout_s,
        kwargs={"row_factory": dict_row, "autocommit": True, "options": options},
        check=AsyncConnectionPool.check_connection,
        open=False,
    )
    await _pool.open(wait=False)


async def close_pool() -> None:
    if _pool is not None:
        await _pool.close()


@asynccontextmanager
async def connection() -> AsyncIterator[Connection]:
    """A connection in autocommit mode, for single reads."""
    if _pool is None:
        raise RuntimeError("database pool is not open")
    async with _pool.connection() as conn:
        yield conn


@asynccontextmanager
async def transaction() -> AsyncIterator[Connection]:
    async with connection() as conn, conn.transaction():
        yield conn


async def ping() -> bool:
    try:
        async with connection() as conn:
            await conn.execute("SELECT 1")
        return True
    except psycopg.Error, OSError:
        return False
