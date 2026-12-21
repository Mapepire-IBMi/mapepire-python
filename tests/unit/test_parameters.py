"""Unit tests for binding Python parameter types."""

import datetime
import json
from decimal import Decimal

import pytest
from pep249 import OperationalError, ProgrammingError

from mapepire_python import QueryOptions
from mapepire_python.client.async_sql_job import AsyncSQLJob
from mapepire_python.client.query import Query
from mapepire_python.parameters import accepts_base64, date_template, to_bindable
from mapepire_python.pool.pool_query import PoolQuery

UTC = datetime.timezone.utc


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, None),
        ("a", "a"),
        (1, 1),
        (1.5, 1.5),
        (True, 1),
        (False, 0),
        (Decimal("1.10"), "1.10"),
        (Decimal("1E+3"), "1000"),
        (datetime.date(1, 1, 1), "0001-01-01"),
        (datetime.time(1, 2, 3, 4), "01:02:03"),
        (datetime.datetime(1, 1, 1), "0001-01-01 00:00:00.000000"),
        (datetime.datetime(2024, 2, 29, 1, 2, 3, 4, UTC), "2024-02-29 01:02:03.000004"),
        ([(True,), [Decimal("2.0")]], [[1], ["2.0"]]),
        ({"a": True}, {"a": 1}),
    ],
)
def test_to_bindable(value, expected):
    result = to_bindable(value)
    assert (result, type(result)) == (expected, type(expected))


@pytest.mark.parametrize("cls", [bytes, bytearray, memoryview])
@pytest.mark.parametrize("use_base64, expected", [(True, "Af8="), (False, "01ff")])
def test_binary(cls, use_base64, expected):
    assert to_bindable(cls(b"\x01\xff"), use_base64) == expected


@pytest.mark.parametrize(
    "version, expected",
    [("2.3.6", False), ("2.4.0", True), ("2.10.0", True), ("3.0.0-rc1", True)],
)
def test_accepts_base64(version, expected):
    assert accepts_base64(version) is expected


def test_unrecognized_version():
    with pytest.raises(OperationalError):
        accepts_base64("")


VERSIONS = pytest.mark.parametrize("version, expected", [("2.3.6", "01ff"), ("2.4.0", "Af8=")])


def _version(version):
    return {"id": "v", "success": True, "version": version}


@VERSIONS
@pytest.mark.parametrize("method", ["run", "prepare_sql_execute"])
def test_query_asks_version_once(mock_sql_job, make_query_result, version, expected, method):
    job, socket = mock_sql_job
    socket.add_response(json.dumps(_version(version)))
    for _ in range(2):
        socket.add_response(make_query_result())
        getattr(Query(job, "VALUES ?", QueryOptions(parameters=[[b"\x01\xff"]])), method)()
    sent = [json.loads(m) for m in socket.sent]
    assert [m["type"] for m in sent] == ["getversion"] + ["prepare_sql_execute"] * 2
    assert [m["parameters"] for m in sent[1:]] == [[[expected]]] * 2


@VERSIONS
async def test_pool_query_asks_version_once(make_query_result, version, expected):
    job = AsyncSQLJob()
    sent = []

    async def send(content):
        sent.append(json.loads(content))
        is_version = sent[-1]["type"] == "getversion"
        return _version(version) if is_version else json.loads(make_query_result())

    job.send = send  # type: ignore[method-assign]
    for _ in range(2):
        await PoolQuery(job, "VALUES ?", QueryOptions(parameters=[b"\x01\xff"])).run()
    assert [m["type"] for m in sent] == ["getversion"] + ["prepare_sql_execute"] * 2
    assert [m["parameters"] for m in sent[1:]] == [[expected]] * 2


@pytest.mark.parametrize(
    "shown, expected",
    [
        ("2024-02-29", "0001-12-31"),
        ("24/02/29", "0001-12-31"),
        ("02/29/24", "12/31/0001"),
        ("02/29/2024", "12/31/0001"),
        ("29/02/24", "31/12/0001"),
        ("29.02.2024", "31/12/0001"),
        ("24/060", "0001/365"),
    ],
)
def test_date_follows_server_format(shown, expected):
    assert to_bindable(datetime.date(1, 12, 31), date_format=date_template(shown)) == expected


SHOWN_DATE = {"data": [["02/29/24"]], "is_done": True, "has_results": True}
DATES = QueryOptions(parameters=[[datetime.date(2024, 2, 29)]])


def test_query_asks_date_format_once(mock_sql_job, make_query_result):
    job, socket = mock_sql_job
    socket.add_response(make_query_result(**SHOWN_DATE))
    for _ in range(2):
        socket.add_response(make_query_result())
        Query(job, "VALUES ?", DATES).run()
    sent = [json.loads(m) for m in socket.sent]
    assert [m["type"] for m in sent] == ["sql"] + ["prepare_sql_execute"] * 2
    assert [m["parameters"] for m in sent[1:]] == [[["02/29/2024"]]] * 2


async def test_pool_query_asks_date_format_once(make_query_result):
    job = AsyncSQLJob()
    job.socket = object()  # type: ignore[assignment]
    sent = []

    async def send(content):
        sent.append(json.loads(content))
        is_format = sent[-1]["type"] == "sql"
        return json.loads(make_query_result(**(SHOWN_DATE if is_format else {})))

    job.send = send  # type: ignore[method-assign]
    for _ in range(2):
        await PoolQuery(job, "VALUES ?", DATES).run()
    assert [m["type"] for m in sent] == ["sql"] + ["prepare_sql_execute"] * 2
    assert [m["parameters"] for m in sent[1:]] == [[["02/29/2024"]]] * 2


def test_datetime_does_not_ask_date_format(mock_sql_job, make_query_result):
    job, socket = mock_sql_job
    socket.add_response(make_query_result())
    Query(job, "VALUES ?", QueryOptions(parameters=[datetime.datetime(2024, 2, 29)])).run()
    assert [json.loads(m)["type"] for m in socket.sent] == ["prepare_sql_execute"]


def test_version_request_failure(mock_sql_job):
    job, socket = mock_sql_job
    socket.add_response(json.dumps({"id": "v", "success": False, "error": "nope"}))
    with pytest.raises(OperationalError, match="nope"):
        job.get_version()


def test_unsupported_type_is_not_sent(mock_sql_job):
    job, socket = mock_sql_job
    with pytest.raises(ProgrammingError, match="object"):
        Query(job, "VALUES ?", QueryOptions(parameters=[object()])).run()
    assert socket.sent == []


@pytest.mark.parametrize("attr", ["_server_accepts_base64", "_server_date_format"])
def test_reconnect_forgets_server_details(mock_sql_job, mock_creds, attr):
    job, _ = mock_sql_job
    setattr(job, attr, "old")
    job._parse_connection_input(mock_creds)
    assert getattr(job, attr) is None
