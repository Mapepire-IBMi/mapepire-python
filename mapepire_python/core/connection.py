import logging
from pathlib import Path
from typing import Any, Dict, Optional, Sequence, Union

import pep249
from pep249 import ProcArgs, QueryParameters, SQLQuery

from ..client.sql_job import SQLJob
from ..core.cursor import Cursor
from ..core.exceptions import NotSupportedError, convert_runtime_errors
from ..core.utils import raise_if_closed
from ..data_types import DaemonServer

__all__ = ["Connection"]

logger = logging.getLogger(__name__)

COMMIT = "COMMIT"
ROLLBACK = "ROLLBACK"
AUTO_COMMIT = "auto commit"


def is_autocommit(options: Dict[str, Any]) -> bool:
    """Whether a connection opened with these JDBC options starts in autocommit mode."""
    return str(options[AUTO_COMMIT]).lower() == "true"


def autocommit_sql(autocommit: bool, options: Dict[str, Any]) -> str:
    """The statement that turns autocommit on or off for an open connection."""
    if is_autocommit(options):
        # The server would turn autocommit back on at the next COMMIT.
        raise NotSupportedError(
            "autocommit cannot be turned off on a connection opened with 'auto commit=true'; "
            "open it without that option and set autocommit to True instead"
        )
    level = "none" if autocommit else options.get("transaction isolation", "read uncommitted")
    # READ UNCOMMITTED is READ ONLY unless told otherwise.
    mode = "NO COMMIT" if level.lower() == "none" else f"{level.upper()}, READ WRITE"
    return f"SET TRANSACTION ISOLATION LEVEL {mode}"


class Connection(pep249.CursorExecuteMixin, pep249.ConcreteErrorMixin, pep249.Connection):
    """
    A DB API 2.0 compliant connection for Mapepire, as outlined in
    PEP 249.

    Transactions are on by default: call `commit()` to keep changes, or set
    `autocommit` to True.

    Can be constructed by passing a connection details object as a dict,
    or a `DaemonServer` object:

    ```
    from mapepire_python import connect
    from mapepire_python.data_types import DaemonServer
    creds = DaemonServer(
        host=SERVER,
        port=PORT,
        user=USER,
        password=PASS,
        ignoreUnauthorized=True
    )
    with connect(creds) as conn:
        with conn.execute("select * from sample.employee") as cur:
            print(await cur.fetchone())

    ```
    """

    @convert_runtime_errors
    def __init__(
        self,
        database: Union[DaemonServer, dict, Path],
        opts: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> None:
        super().__init__()
        self._closed = False
        logger.info("Opening connection")
        self._options = {AUTO_COMMIT: "false", **(opts or {})}
        self._autocommit = is_autocommit(self._options)
        self.job = SQLJob(creds=database, options=self._options, **kwargs)
        self.job.connect(database, **kwargs)

    @property
    def autocommit(self) -> bool:
        """Whether each statement takes effect at once. Changing it commits pending work."""
        return self._autocommit

    @autocommit.setter
    @raise_if_closed
    @convert_runtime_errors
    def autocommit(self, value: bool) -> None:
        if value == self._autocommit:
            return
        statement = autocommit_sql(value, self._options)
        self.commit()
        self.job.query_and_run(statement)
        self._autocommit = value

    @raise_if_closed
    @convert_runtime_errors
    def cursor(
        self,
    ) -> Cursor:
        return Cursor(self, self.job)

    @convert_runtime_errors
    def close(self) -> None:
        if self._closed:
            return

        logger.info("Closing connection: job_id=%s", self.job.id)
        self.job.close()
        self._closed = True

    def execute(self, operation: str, parameters: Optional[QueryParameters] = None) -> Cursor:
        return self.cursor().execute(operation, parameters)

    def executemany(self, operation: str, seq_of_parameters: Sequence[QueryParameters]) -> Cursor:
        return self.cursor().executemany(operation, seq_of_parameters)

    def callproc(self, procname: str, parameters: Optional[ProcArgs] = None) -> Optional[ProcArgs]:
        cursor = self.cursor()
        cursor.callproc(procname, parameters)
        return parameters

    def executescript(self, script: SQLQuery) -> Cursor:
        """A lazy implementation of SQLite's `executescript`."""
        return self.execute(script)

    def commit(self) -> None:
        self.job.query_and_run(COMMIT)

    def rollback(self) -> None:
        self.job.query_and_run(ROLLBACK)
