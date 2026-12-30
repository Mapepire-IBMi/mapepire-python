"""Transactions are on by default, and autocommit can be switched on an open connection."""

from unittest.mock import AsyncMock, patch

import pytest
from pep249 import NotSupportedError, OperationalError, ProgrammingError

from mapepire_python.asyncio.connection import AsyncConnection
from mapepire_python.core.connection import Connection
from mapepire_python.data_types import JobStatus

NO_COMMIT = "SET TRANSACTION ISOLATION LEVEL NO COMMIT"
READ_UNCOMMITTED = "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED, READ WRITE"
READ_COMMITTED = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE"

OPTIONS = pytest.mark.parametrize(
    "opts, expected, autocommit",
    [
        (None, {"auto commit": "false"}, False),
        ({"naming": "sql"}, {"auto commit": "false", "naming": "sql"}, False),
        ({"auto commit": "true"}, {"auto commit": "true"}, True),
        ({"auto commit": True}, {"auto commit": True}, True),
    ],
)
LEVELS = pytest.mark.parametrize(
    "opts, statement",
    [
        ({}, READ_UNCOMMITTED),
        ({"transaction isolation": "read committed"}, READ_COMMITTED),
        ({"transaction isolation": "none"}, NO_COMMIT),
    ],
)


@pytest.fixture
def job_cls():
    with patch("mapepire_python.core.connection.SQLJob") as job_cls:
        yield job_cls


@pytest.fixture
def async_job_cls():
    with patch("mapepire_python.asyncio.connection.AsyncSQLJob") as job_cls:
        job = job_cls.return_value
        job.status = JobStatus.Ready
        job.connect = AsyncMock()
        job.query_and_run = AsyncMock()
        job.query.return_value.run = AsyncMock()
        yield job_cls


def sent(job_cls):
    return [call.args[0] for call in job_cls.return_value.query_and_run.call_args_list]


@OPTIONS
def test_options(job_cls, mock_creds, opts, expected, autocommit):
    conn = Connection(mock_creds, opts)
    assert job_cls.call_args.kwargs["options"] == expected
    assert conn.autocommit is autocommit


@LEVELS
def test_toggle(job_cls, mock_creds, opts, statement):
    conn = Connection(mock_creds, opts)
    conn.autocommit = True
    assert conn.autocommit is True
    conn.autocommit = False
    assert conn.autocommit is False
    assert sent(job_cls) == ["COMMIT", NO_COMMIT, "COMMIT", statement]


def test_cannot_turn_off_when_opened_in_autocommit(job_cls, mock_creds):
    conn = Connection(mock_creds, {"auto commit": "true"})
    with pytest.raises(NotSupportedError):
        conn.autocommit = False
    assert conn.autocommit is True
    assert sent(job_cls) == []


def test_set_autocommit_on_closed_connection_raises(job_cls, mock_creds):
    conn = Connection(mock_creds)
    conn.close()
    with pytest.raises(ProgrammingError, match="closed connection"):
        conn.autocommit = True


def test_leaving_cursor_block_does_not_commit(job_cls, mock_creds):
    conn = Connection(mock_creds)
    with conn.cursor():
        pass
    assert sent(job_cls) == []


@OPTIONS
async def test_async_options(async_job_cls, mock_creds, opts, expected, autocommit):
    conn = AsyncConnection(mock_creds, opts)
    assert async_job_cls.call_args.kwargs["options"] == expected
    assert conn.autocommit is autocommit


@LEVELS
async def test_async_toggle(async_job_cls, mock_creds, opts, statement):
    conn = AsyncConnection(mock_creds, opts)
    await conn.set_autocommit(True)
    assert conn.autocommit is True
    await conn.set_autocommit(False)
    assert conn.autocommit is False
    assert sent(async_job_cls) == [NO_COMMIT, statement]
    assert [c.args[0] for c in async_job_cls.return_value.query.call_args_list] == ["COMMIT"] * 2


async def test_async_cannot_turn_off_when_opened_in_autocommit(async_job_cls, mock_creds):
    conn = AsyncConnection(mock_creds, {"auto commit": "true"})
    with pytest.raises(NotSupportedError):
        await conn.set_autocommit(False)


async def test_async_commit_after_dropped_connection_raises(async_job_cls, mock_creds):
    job = async_job_cls.return_value
    job.status = JobStatus.NotStarted  # stays so after connect(), as if the connection dropped
    conn = AsyncConnection(mock_creds)
    await conn.cursor()
    with pytest.raises(OperationalError):
        await conn.commit()
    job.connect.assert_awaited_once()


async def test_async_leaving_cursor_block_does_not_commit(async_job_cls, mock_creds):
    conn = AsyncConnection(mock_creds)
    async with await conn.cursor():
        pass
    async_job_cls.return_value.query.assert_not_called()
