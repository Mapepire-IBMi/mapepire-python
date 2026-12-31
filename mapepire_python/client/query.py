import dataclasses
import json
import logging
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, Generic, List, Mapping, Optional, Sequence, TypeVar, Union

from mapepire_python.websocket import handle_ws_errors

from ..data_types import (
    BaseRequest,
    ClRequest,
    PrepareSqlExecuteRequest,
    QueryOptions,
    QueryResult,
    RcclRequest,
    SqlCloseRequest,
    SqlCloseResponse,
    SqlMoreRequest,
    SqlMoreResponse,
    SqlRequest,
)
from ..parameters import ISO_DATE, has_binary, has_date, to_bindable
from ..results import convert_numbers
from .sql_job import SQLJob

T = TypeVar("T")

logger = logging.getLogger(__name__)


class QueryState(Enum):
    NOT_YET_RUN = (1,)
    RUN_MORE_DATA_AVAIL = (2,)
    RUN_DONE = (3,)
    ERROR = 4


class Query(Generic[T]):

    def __init__(self, job: SQLJob, query: str, opts: QueryOptions) -> None:
        self.job = job
        self.sql: str = query
        self.is_prepared: bool = True if opts.parameters is not None else False
        self.parameters: Union[Sequence[Any], Mapping[Union[str, int], Any]] = (
            opts.parameters if opts.parameters is not None else []
        )
        self.is_remote_cl_command: Optional[bool] = opts.isRemoteClCommand
        self.is_cl_command: Optional[bool] = opts.isClCommand or opts.isRemoteClCommand
        self.should_auto_close: Optional[bool] = opts.autoClose
        self.is_terse_results: Optional[bool] = opts.isTerseResults

        self._rows_to_fetch: int = 100
        self.state: QueryState = QueryState.NOT_YET_RUN
        self._correlation_id: Optional[str] = None
        self._columns: List[Dict[str, Any]] = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def __str__(self):
        return f"Query(job={str(self.job)}, sql={self.sql}, parameters={self.parameters}, correlation_id={self._correlation_id})"

    def _execute_query(self, request: BaseRequest) -> Dict[str, Any]:
        if isinstance(request, PrepareSqlExecuteRequest):
            params = request.parameters
            use_base64 = has_binary(params) and self.job._accepts_base64()
            date_format = self.job._date_format() if has_date(params) else ISO_DATE
            request.parameters = to_bindable(params, use_base64, date_format)
        self.job.send(json.dumps(dataclasses.asdict(request)))
        if self.job._socket is None:
            raise RuntimeError("SQL Job not connected")
        query_result: Dict[str, Any] = json.loads(self.job._socket.recv(), parse_float=Decimal)
        # Only the first response of a query carries metadata; later pages reuse it.
        self._columns = (query_result.get("metadata") or {}).get("columns") or self._columns
        convert_numbers(query_result, self._columns)
        return query_result

    @handle_ws_errors
    def prepare_sql_execute(self):
        # check Query state first
        if self.state == QueryState.RUN_DONE:
            raise Exception("Statement has already been fully run")

        if self.is_cl_command:
            return self.run()

        logger.debug("Preparing and executing query")
        query_result = QueryResult.from_dict(  # type: ignore
            self._execute_query(
                PrepareSqlExecuteRequest(
                    id=self.job._get_unique_id("prepare_sql_execute"),
                    sql=self.sql,
                    terse=self.is_terse_results,
                    parameters=self.parameters,
                )
            )
        )
        self.state = QueryState.RUN_DONE if query_result.is_done else QueryState.RUN_MORE_DATA_AVAIL

        if not query_result.success:
            self.state = QueryState.ERROR
            error_list = {
                k: v
                for k, v in {
                    "error": query_result.error,
                    "sql_state": query_result.sql_state,
                    "sql_rc": query_result.sql_rc,
                }.items()
                if v
            }
            if not error_list:
                error_list["error"] = "failed to run query for unknown reason"
            logger.error("Query preparation failed: %s", error_list)
            raise RuntimeError(error_list)

        self._correlation_id = query_result.id
        logger.debug(
            "Query prepared: correlation_id=%s done=%s", self._correlation_id, query_result.is_done
        )

        return query_result

    @handle_ws_errors
    def run(self, rows_to_fetch: Optional[int] = None) -> Dict[str, Any]:
        if rows_to_fetch is None:
            rows_to_fetch = self._rows_to_fetch
        else:
            self._rows_to_fetch = rows_to_fetch

        # check Query state first
        if self.state == QueryState.RUN_MORE_DATA_AVAIL:
            raise Exception("Statement has already been run")
        elif self.state == QueryState.RUN_DONE:
            raise Exception("Statement has already been fully run")

        logger.debug("Executing query: rows_to_fetch=%s", rows_to_fetch)

        request: BaseRequest
        if self.is_remote_cl_command:
            request = RcclRequest(
                id=self.job._get_unique_id("rcclcommand"),
                cmd=self.sql,
            )
        elif self.is_cl_command:
            request = ClRequest(
                id=self.job._get_unique_id("clcommand"),
                cmd=self.sql,
                terse=self.is_terse_results,
            )
        elif self.is_prepared:
            request = PrepareSqlExecuteRequest(
                id=self.job._get_unique_id("query"),
                sql=self.sql,
                terse=self.is_terse_results,
                rows=rows_to_fetch,
                parameters=self.parameters,
            )
        else:
            request = SqlRequest(
                id=self.job._get_unique_id("query"),
                sql=self.sql,
                terse=self.is_terse_results,
                rows=rows_to_fetch,
                parameters=self.parameters,
            )

        query_result = QueryResult.from_dict(self._execute_query(request))  # type: ignore

        # CL commands return all messages in one response; mapepire-server 2.5.0+ omits is_done for them
        if self.is_cl_command:
            query_result.is_done = True

        self.state = QueryState.RUN_DONE if query_result.is_done else QueryState.RUN_MORE_DATA_AVAIL

        if not query_result.success and not self.is_cl_command:
            self.state = QueryState.ERROR
            error_list = {
                k: v
                for k, v in {
                    "error": query_result.error,
                    "sql_state": query_result.sql_state,
                    "sql_rc": query_result.sql_rc,
                }.items()
                if v
            }
            if not error_list:
                error_list["error"] = "failed to run query for unknown reason"
            logger.error("Query execution failed: %s", error_list)
            raise RuntimeError(error_list)

        self._correlation_id = query_result.id
        logger.debug(
            "Query executed: correlation_id=%s done=%s", self._correlation_id, query_result.is_done
        )

        return query_result

    @handle_ws_errors
    def fetch_more(self, rows_to_fetch: Optional[int] = None) -> SqlMoreResponse:
        if rows_to_fetch is None:
            rows_to_fetch = self._rows_to_fetch
        else:
            self._rows_to_fetch = rows_to_fetch

        if self.state == QueryState.NOT_YET_RUN:
            raise Exception("Statement has not been run")
        elif self.state == QueryState.RUN_DONE:
            raise Exception("Statement has already been fully run")

        assert self._correlation_id is not None
        logger.debug(
            "Fetching more rows: rows=%s correlation_id=%s", rows_to_fetch, self._correlation_id
        )
        self._rows_to_fetch = rows_to_fetch
        query_result = SqlMoreResponse.from_dict(  # type: ignore
            self._execute_query(
                SqlMoreRequest(
                    id=self.job._get_unique_id("fetchMore"),
                    cont_id=self._correlation_id,
                    sql=self.sql,
                    rows=rows_to_fetch,
                )
            )
        )

        self.state = QueryState.RUN_DONE if query_result.is_done else QueryState.RUN_MORE_DATA_AVAIL

        if not query_result.success:
            self.state = QueryState.ERROR
            logger.error("Fetch failed: %s", query_result.error)
            raise RuntimeError(query_result.error or "Failed to run Query (unknown error)")

        return query_result

    @handle_ws_errors
    def close(self):
        if self.job._socket is None:
            raise Exception("SQL Job not connected")
        logger.debug("Closing query: correlation_id=%s", self._correlation_id)
        if self._correlation_id and self.state is not QueryState.RUN_DONE:
            self.state = QueryState.RUN_DONE
            return SqlCloseResponse.from_dict(  # type: ignore
                self._execute_query(
                    SqlCloseRequest(
                        id=self.job._get_unique_id("sqlclose"),
                        cont_id=self._correlation_id,
                    )
                )
            )
        elif not self._correlation_id:
            self.state = QueryState.RUN_DONE
