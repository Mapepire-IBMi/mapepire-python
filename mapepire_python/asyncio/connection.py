import logging
from pathlib import Path
from typing import Any, Dict, Optional, Sequence, Union

from pep249 import aiopep249
from pep249.aiopep249 import ProcArgs, ProcName, QueryParameters, SQLQuery

from ..client.async_sql_job import AsyncSQLJob
from ..core.connection import AUTO_COMMIT, autocommit_sql, is_autocommit
from ..core.exceptions import OperationalError, convert_runtime_errors
from ..data_types import DaemonServer, JobStatus
from .cursor import AsyncCursor

logger = logging.getLogger(__name__)


class AsyncConnection(aiopep249.AsyncCursorExecuteMixin, aiopep249.AsyncConnection):
    """
    A DB API 2.0 compliant async connection for Mapepire, as outlined in
    PEP 249.

    Transactions are on by default: call `commit()` to keep changes, or
    `set_autocommit(True)`.

    Backed by AsyncSQLJob — native async WebSocket I/O, no thread delegation.

    ```
    import asyncio
    from mapepire_python.asyncio import connect
    from mapepire_python.data_types import DaemonServer
    creds = DaemonServer(
        host=SERVER,
        port=PORT,
        user=USER,
        password=PASS,
        ignoreUnauthorized=True
    )

    >>> async def main():
    ...    async with connect(creds) as conn:
    ...        async with await conn.execute("select * from sample.employee") as cur:
    ...            print(await cur.fetchone())

    >>> if __name__ == '__main__':
    ...     asyncio.run(main())

    ```
    """

    def __init__(
        self,
        database: Union[DaemonServer, dict, Path],
        opts: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> None:
        super().__init__()
        self._options = {AUTO_COMMIT: "false", **(opts or {})}
        self._autocommit = is_autocommit(self._options)
        self._job = AsyncSQLJob(options=self._options)
        self._opened = False
        self._database = database
        self._kwargs = kwargs

    async def _ensure_connected(self) -> None:
        if self._job.status == JobStatus.NotStarted:
            if self._opened:
                # Reconnecting would silently lose uncommitted work.
                raise OperationalError("Connection to Mapepire server closed")
            logger.debug("Opening async connection")
            await self._job.connect(self._database, **self._kwargs)
            self._opened = True

    @property
    def autocommit(self) -> bool:
        """Whether each statement takes effect at once. Change it with `set_autocommit()`."""
        return self._autocommit

    @convert_runtime_errors
    async def set_autocommit(self, value: bool) -> None:
        """Turn autocommit on or off, committing pending work first."""
        if value == self._autocommit:
            return
        statement = autocommit_sql(value, self._options)
        await self.commit()
        await self._job.query_and_run(statement)
        self._autocommit = value

    async def cursor(self) -> AsyncCursor:
        await self._ensure_connected()
        return AsyncCursor(self, self._job)

    async def close(self) -> None:
        logger.debug("Closing async connection")
        await self._job.close()

    async def execute(
        self, operation: SQLQuery, parameters: Optional[QueryParameters] = None
    ) -> AsyncCursor:
        cursor = await self.cursor()
        return await cursor.execute(operation, parameters)

    async def executemany(
        self, operation: SQLQuery, seq_of_parameters: Sequence[QueryParameters]
    ) -> AsyncCursor:
        cursor = await self.cursor()
        return await cursor.executemany(operation, seq_of_parameters)

    async def callproc(
        self, procname: ProcName, parameters: Optional[ProcArgs] = None
    ) -> Optional[ProcArgs]:
        cursor = await self.cursor()
        return await cursor.callproc(procname, parameters)

    async def executescript(self, script: SQLQuery) -> AsyncCursor:
        """A lazy implementation of SQLite's `executescript`."""
        return await self.execute(script)

    def _raise_if_closed(self) -> None:
        closed_statuses = {
            status
            for status in (
                getattr(JobStatus, "Closed", None),
                getattr(JobStatus, "Closing", None),
                getattr(JobStatus, "Ended", None),
                getattr(JobStatus, "Stopped", None),
            )
            if status is not None
        }
        if self._job.status in closed_statuses:
            raise RuntimeError("Connection is closed")

    async def commit(self) -> None:
        self._raise_if_closed()
        logger.debug("Committing transaction")
        await self.execute("COMMIT")

    async def rollback(self) -> None:
        self._raise_if_closed()
        logger.debug("Rolling back transaction")
        await self.execute("ROLLBACK")
