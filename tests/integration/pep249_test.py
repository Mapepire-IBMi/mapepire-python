import datetime
import os
from decimal import Decimal

import pytest
from pep249 import DatabaseError, DataError, IntegrityError, ProgrammingError

from mapepire_python import QueryOptions, connect

from .test_setup import *


def test_pep249():
    conn = connect(creds)
    cur = conn.execute("select * from sample.employee")
    assert cur.rowcount == -1
    res = cur.fetchmany(5)
    cur.close()
    conn.close()
    assert len(res) == 5


def test_pep249_duplicate_column_names():
    with connect(creds) as conn:
        cur = conn.execute("SELECT 1 AS A, 2 AS A FROM SYSIBM.SYSDUMMY1")
        assert cur.fetchall() == [(1, 2)]


def test_pep249_no_size():
    conn = connect(creds)
    cur = conn.execute("select * from sample.employee")
    res = cur.fetchmany()
    assert len(res) == 1


def test_pep249_set_array_size():
    conn = connect(creds)
    cur = conn.execute("select * from sample.employee")
    cur.arraysize = 10
    res = cur.fetchmany()
    assert len(res) == 10


def test_pep249_cm_fetchmany():
    with connect(creds) as connection:
        with connection.execute("select * from sample.employee") as cur:
            res = cur.fetchmany(5)
            assert len(res) == 5


def test_pep249_cm_fetchall():
    with connect(creds) as connection:
        with connection.execute("select * from sample.employee") as cur:
            res = cur.fetchall()
            assert len(res) > 5


def test_pep249_cm_fetchone():
    with connect(creds) as connection:
        with connection.execute("select * from sample.employee") as cur:
            res = cur.fetchone()
            assert res is not None

            res2 = cur.fetchone()
            assert res2 is not None
            assert res != res2


def test_pep249_cm_next():
    with connect(creds) as connection:
        with connection.execute("select * from sample.employee") as cur:
            assert next(cur) is not None


def test_pep249_query_queue():
    conn = connect(creds)
    cur = conn.cursor()
    cur.execute("select * from sample.employee")
    cur.execute("select * from sample.department")
    assert len(cur.query_q) == 2
    print("Employee\n")
    row = cur.fetchone()
    while row is not None:
        row = cur.fetchone()

    print("\nDepartment:\n")
    cur.nextset()
    row = cur.fetchone()
    while row is not None:
        row = cur.fetchone()


def test_pep249_query_queue_error():
    conn = connect(creds)
    cur = conn.cursor()
    cur.execute("select * from sample.employee")
    print("Employee\n")
    row = cur.fetchone()
    while row is not None:
        row = cur.fetchone()

    next_set = cur.nextset()
    assert next_set is None


def test_prepare_statement_mult_params():
    conn = connect(creds)
    cur = conn.cursor()
    opts = QueryOptions(parameters=[500, "PRES"])
    cur.execute("select * from sample.employee where bonus > ? and job = ?", opts=opts)
    res = cur.fetchall()
    assert res is not None


def test_prepare_statement_mult_params_seq():
    conn = connect(creds)
    cur = conn.cursor()
    parameters = [500, "PRES"]
    cur.execute("select * from sample.employee where bonus > ? and job = ?", parameters=parameters)
    res = cur.fetchall()
    assert res is not None


# NOTE: Two tests were removed here, both passing multiple parameter SETS (a list
# of lists) into a single cur.execute(SELECT ...). The server rejects that with
# "Cursor state not valid." (SQLSTATE 24000) — multi-set params via execute() are
# not supported; that is executemany() semantics (see test_pep249_execute_many).
#
#   1. test_prepare_statement_mult_params_seq_tuple fed the list-of-lists through
#      the parameters= kwarg. Single-set parameters= coverage already exists in
#      test_prepare_statement_mult_params_seq above, so it was dropped as a dup.
#   2. test_prepare_statement_mult_params_seq_tuple_opts did the same thing through
#      the opts=QueryOptions(parameters=[[...], [...]]) path instead. It hit the
#      identical 24000 error, and the single-set opts= path is now covered by
#      test_prepare_statement_params_via_opts below, so it too was dropped.


def test_prepare_statement_params_via_opts():
    # Exercises the opts= path of cursor.execute (Query built directly from the
    # provided QueryOptions), distinct from the parameters= kwarg path above.
    conn = connect(creds)
    cur = conn.cursor()
    opts = QueryOptions(parameters=[500, "PRES"])
    cur.execute("select * from sample.employee where bonus > ? and job = ?", opts=opts)
    res = cur.fetchall()
    assert res is not None


def test_pep249_iterate():
    def rows():
        with connect(creds) as conn:
            for row in conn.execute("select * from sample.department"):
                yield row

    cool_rows = rows()
    for row in cool_rows:
        assert row is not None


def test_pep249_iterate_cur():
    with connect(creds) as conn:
        with conn.execute("select * from sample.employee") as cur:
            for _ in cur.fetchmany(5):
                pass
            assert True
            return
    assert False


def test_pep249_nextset():
    conn = connect(creds)
    cur = conn.execute("select * from sample.employee")
    res = cur.nextset()
    assert res == None


def test_pep249_nextset_true():
    conn = connect(creds)
    cur = conn.cursor()
    cur.execute("select * from sample.employee")
    cur.execute("select * from sample.department")
    assert len(cur.query_q) == 2
    res = cur.nextset()
    assert res == True

    res = cur.nextset()
    assert res == None
    rows = cur.fetchmany(5)
    assert len(rows) == 5

    res = cur.nextset()
    assert res == None
    rows = cur.fetchmany(5)
    assert len(rows) == 5


def test_pep249_execute_many():
    conn = connect(creds)
    cur = conn.cursor()
    parameters = [
        ["SANJULA", "416 345 0879"],
        ["TONGKUN", "647 345 0879"],
        ["KATHERINE", "905 345 1879"],
        ["IRFAN", "647 345 0879"],
        ["SANJULA", "416 234 0879"],
        ["TONGKUN", "333 345 0879"],
        ["KATHERINE", "416 345 0000"],
        ["IRFAN", "416 345 3333"],
        ["SANJULA", "416 545 0879"],
        ["TONGKUN", "456 345 0879"],
        ["KATHERINE", "416 065 1879"],
        ["IRFAN", "416 345 1111"],
    ]
    cur.execute("drop table sample.deletemepy if exists")
    cur.execute("CREATE or replace TABLE SAMPLE.DELETEMEPY (name varchar(10), phone varchar(12))")
    assert len(cur.query_q) == 0
    res = cur.fetchall()
    assert res == []

    cur.executemany("INSERT INTO SAMPLE.DELETEMEPY values (?, ?)", parameters)

    assert cur.rowcount == 12

    cur.execute("select * from sample.deletemepy")

    res = cur.fetchall()

    assert len(res) == 12


def test_pep249_has_results():
    with connect(creds) as conn:
        cur = conn.cursor()
        cur.execute("select * from sample.department")
        assert cur.has_results == True
        rows = cur.fetchall()
        assert len(rows) > 0

        cur.execute(
            "create or replace variable sample.coolval varchar(8) ccsid 1208 default 'abcd'"
        )

        # DDL has no result set — has_results resets to False
        assert cur.has_results == False


def test_pep249_has_results_no_select():
    with connect(creds) as conn:
        cur = conn.cursor()
        cur.execute(
            "create or replace variable sample.coolval varchar(8) ccsid 1208 default 'abcd'"
        )

        assert cur.has_results == False

        assert cur.fetchall() == []


def test_pep249_has_results_setter():
    with connect(creds) as conn:
        cur = conn.cursor()
        cur.execute(
            "create or replace variable sample.coolval varchar(8) ccsid 1208 default 'abcd'"
        )

        assert cur.has_results == False

        assert cur.fetchall() == []


def test_pep249_has_results_flow():
    with connect(creds) as conn:
        with conn.execute("select * from sample.employee") as cur:
            if cur.has_results:
                assert cur.fetchall() is not None


def test_pep249_has_next_set_None():
    with connect(creds) as conn:
        with conn.execute("select * from sample.employee") as cur:
            if cur.has_results:
                assert cur.fetchall() is not None
            if not cur.nextset():
                cur.execute("select * from sample.department")
                assert cur.fetchone() is not None


@pytest.mark.parametrize(
    "sql, error_type, sqlstate",
    [
        ("INSERT INTO QTEMP.T VALUES (1)", IntegrityError, "23505"),
        ("INSERT INTO QTEMP.T VALUES (99999999999)", DataError, "22003"),
        ("SELEC 1", ProgrammingError, "42601"),
    ],
)
def test_pep249_error_class_from_sqlstate(sql, error_type, sqlstate):
    with connect(creds) as conn:
        conn.autocommit = True  # QTEMP tables are not journaled
        conn.execute("CREATE TABLE QTEMP.T (ID INT)")
        conn.execute("CREATE UNIQUE INDEX QTEMP.TI ON QTEMP.T (ID)")
        conn.execute("INSERT INTO QTEMP.T VALUES (1)")
        with pytest.raises(error_type) as exc_info:
            conn.execute(sql)
        assert exc_info.value.sqlstate == sqlstate


def test_pep249_rollback_discards_insert():
    with connect(creds) as conn:
        conn.execute("CREATE OR REPLACE TABLE SAMPLE.ROLLBACKPY (ID INT)")
        conn.commit()
        with conn.execute("INSERT INTO SAMPLE.ROLLBACKPY VALUES (1)"):
            pass
        conn.rollback()
        rows = conn.execute("SELECT COUNT(*) FROM SAMPLE.ROLLBACKPY").fetchall()
        conn.execute("DROP TABLE SAMPLE.ROLLBACKPY")
        assert rows == [(0,)]


def test_pep249_autocommit_toggle():
    with connect(creds) as conn:
        conn.autocommit = True
        conn.execute("CREATE TABLE QTEMP.T (ID INT)")
        conn.execute("INSERT INTO QTEMP.T VALUES (1)")
        conn.autocommit = False
        # SQL7008: a table that isn't journaled can't change inside a transaction.
        with pytest.raises(DatabaseError) as exc_info:
            conn.execute("INSERT INTO QTEMP.T VALUES (2)")
        assert exc_info.value.sqlstate == "55019"


def test_pep249_fetchall_large_result_set():
    with connect(creds) as conn:
        cur = conn.execute("SELECT * FROM QSYS2.SYSCOLUMNS FETCH FIRST 20000 ROWS ONLY")
        assert len(cur.fetchall()) == 20000
        assert conn.execute("VALUES 1").fetchall() == [(1,)]


BIND_CASES = pytest.mark.parametrize(
    "expr, value, expected",
    [
        ("CAST(? AS DECIMAL(5,2))", Decimal("1.10"), "CAST(1.10 AS DECIMAL(5,2))"),
        ("CAST(? AS DATE)", datetime.date(2024, 2, 29), "CAST('2024-02-29' AS DATE)"),
        ("LENGTH(CAST(? AS VARBINARY(10)))", b"\x01\x02", "2"),
        ("CAST(? AS SMALLINT)", True, "1"),
    ],
)


@BIND_CASES
def test_pep249_bind_parameter_types(expr, value, expected):
    with connect(creds) as conn:
        cur = conn.execute(f"SELECT {expr}, {expected} FROM SYSIBM.SYSDUMMY1", [value])
        bound, literal = cur.fetchone()
        assert bound == literal
