"""DECIMAL/NUMERIC/DECFLOAT values are exact ``Decimal``; DOUBLE/REAL/FLOAT values stay ``float``."""

import asyncio
import json

import pytest

from mapepire_python.client.async_sql_job import AsyncSQLJob

# Raw JSON text, because a Python float cannot carry these digits.
TYPES = ["DECIMAL", "NUMERIC", "DECFLOAT", "DOUBLE", "REAL", "DECIMAL", "INTEGER"]
CELLS = ["12345678901234567.89", "5", "1.10", "1.5", "2", "null", "7"]
EXPECTED = "Decimal('12345678901234567.89') Decimal('5') Decimal('1.10') 1.5 2.0 None 7".split()

COLUMNS = [
    {"name": f"C{i}", "type": t, "display_size": 1, "label": ""} for i, t in enumerate(TYPES)
]
TERSE = f"[{', '.join(CELLS)}]"
KEYED = "{" + ", ".join(f'"C{i}": {cell}' for i, cell in enumerate(CELLS)) + "}"


def _pages(row):
    """The execute response, then an sqlmore response, which has no metadata."""
    metadata = json.dumps({"column_count": len(COLUMNS), "job": "", "columns": COLUMNS})
    head = f'"success": true, "has_results": true, "data": [{row}]'
    return [
        f'{{"id": "query2", {head}, "is_done": false, "metadata": {metadata}}}',
        f'{{"id": "fetchMore3", {head}, "is_done": true}}',
    ]


def _reprs(row):
    return [repr(v) for v in (row.values() if isinstance(row, dict) else row)]


class _AsyncSocket:
    """Answers each request with the next page, through the job's real message handler."""

    def __init__(self, pages):
        self._pages = pages
        self._replies = asyncio.Queue()

    async def send(self, content):
        await self._replies.put(self._pages.pop(0))

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self._replies.get()

    async def close(self):
        pass


@pytest.mark.parametrize("row", [TERSE, KEYED])
def test_sync_numeric_types(mock_sql_job, row):
    job, socket = mock_sql_job
    for page in _pages(row):
        socket.add_response(page)
    query = job.query("SELECT")
    rows = query.run().data + query.fetch_more().data
    assert [_reprs(r) for r in rows] == [EXPECTED, EXPECTED]


@pytest.mark.parametrize("row", [TERSE, KEYED])
async def test_async_numeric_types(row):
    job = AsyncSQLJob()
    job.socket = _AsyncSocket(_pages(row))
    job._message_task = asyncio.create_task(job.message_handler())
    query = job.query("SELECT")
    rows = (await query.run()).data + (await query.fetch_more()).data
    await job.close()
    assert [_reprs(r) for r in rows] == [EXPECTED, EXPECTED]


def test_output_parameters(mock_sql_job):
    job, socket = mock_sql_job
    parms = ", ".join(
        f'{{"index": {i}, "type": "{t}", "precision": 1, "scale": 1, "name": "P", "value": {cell}}}'
        for i, (t, cell) in enumerate(zip(TYPES, CELLS))
    )
    # An IN parameter comes back without a value.
    in_parm = '{"index": 9, "type": "DECIMAL", "precision": 1, "scale": 1, "name": "P"}'
    socket.add_response(
        f'{{"id": "q", "success": true, "is_done": true, "output_parms": [{parms}, {in_parm}]}}'
    )
    result = job.query("CALL P(?)").run()
    assert [repr(p.value) for p in result.output_parms] == [*EXPECTED, "None"]
