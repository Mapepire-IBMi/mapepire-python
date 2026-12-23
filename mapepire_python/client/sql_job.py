import dataclasses
import json
import logging
from pathlib import Path
from typing import Any, Dict, Optional, Union

from pep249 import Error, OperationalError
from websockets.sync.client import ClientConnection

from mapepire_python.client.single import LocalSingle, SSHSingle
from mapepire_python.client.websocket_client import WebsocketConnection
from mapepire_python.websocket import handle_ws_errors

from ..base_job import BaseJob
from ..data_types import (
    BaseRequest,
    CLCommandResult,
    ClRequest,
    ConnectionResult,
    ConnectionTechnique,
    ConnectRequest,
    DaemonServer,
    GetVersionRequest,
    JobStatus,
    QueryOptions,
    RcclRequest,
    VersionCheckResult,
)
from ..parameters import DATE_FORMAT_QUERY, accepts_base64, date_template

__all__ = ["SQLJob"]

logger = logging.getLogger(__name__)


class SQLJob(BaseJob):
    def __init__(
        self,
        creds: Optional[Union[DaemonServer, Dict[str, Any], Path]] = None,
        options: Optional[Dict[Any, Any]] = None,
        **kwargs,
    ) -> None:
        super().__init__(creds, options, **kwargs)
        self._socket = None
        self._unique_id_counter: int = 0
        self._reponse_emitter = {}
        self._status: JobStatus = JobStatus.NotStarted
        self._trace_file = None
        self._is_tracing_channeldata: bool = True

        self.__unique_id = self._get_unique_id("sqljob")
        self.id: Optional[str] = None

    def __enter__(self):
        if self.creds:
            self.connect(self.creds, **self.kwargs)
        return self

    def __exit__(self, *args, **kwargs):
        self.close()

    def _get_unique_id(self, prefix: str = "id") -> str:
        """returns a unique id for the job object with the given prefix

        Args:
            prefix (str, optional): _description_. Defaults to "id".

        Returns:
            str: unique id
        """
        self._unique_id_counter += 1
        return f"{prefix}{self._unique_id_counter}"

    def _get_channel(self, db2_server: DaemonServer) -> ClientConnection:
        """returns a websocket connection to the mapepire server

        Args:
            db2_server (DaemonServer): _description_

        Returns:
            WebSocket: websocket connection
        """
        socket = WebsocketConnection(db2_server)
        return socket.connect()

    def get_status(self) -> JobStatus:
        """returns the current status of the job

        Returns:
            JobStatus: job status
        """
        return self._status

    @handle_ws_errors
    def send(self, content: str) -> None:
        """sends content to the mapepire server

        Args:
            content (str): JSON content to be sent
        """
        if self._socket is None:
            raise RuntimeError("SQL Job not connected")
        self._socket.send(content)

    @handle_ws_errors
    def connect(
        self,
        db2_server: Optional[
            Union[DaemonServer, Dict[str, Any], Path, SSHSingle, LocalSingle]
        ] = None,
        **kwargs,
    ) -> Dict[Any, Any]:
        """create connection to the mapepire server

        Args:
            db2_server (Union[DaemonServer, Dict[str, Any], SSHSingle, LocalSingle]): server credentials

        Raises:
            OperationalError: Failed to connect to server

        Returns:
            Dict[Any, Any]: connection results from the server
        """
        if isinstance(db2_server, (SSHSingle, LocalSingle)):
            # May be a different server.
            self._server_accepts_base64 = self._server_date_format = None
            self._socket, technique = db2_server.connect(), db2_server.technique
        else:
            db2_server = self._parse_connection_input(db2_server, **kwargs)
            logger.info("Connecting to %s:%s", db2_server.host, db2_server.port)
            self._socket = self._get_channel(db2_server)
            technique = ConnectionTechnique.TCP.value

        props = ";".join(
            [
                f'{prop}={",".join(self.options[prop]) if isinstance(self.options[prop], list) else self.options[prop]}'
                for prop in self.options
            ]
        )

        connect_req = ConnectRequest(
            id=self._get_unique_id(),
            technique=technique,
            props=props if len(props) > 0 else "",
        )

        self.send(json.dumps(dataclasses.asdict(connect_req)))
        response = self._socket.recv()
        try:
            result = ConnectionResult.from_dict(json.loads(response))  # type: ignore
        except Exception as e:
            logger.error("Failed to parse connect response: %s", e)
            raise OperationalError(f"Failed to parse connect response: {e}") from e

        if result.success:
            self._status = JobStatus.Ready
            self.id = result.job
            logger.info("Connection established: job_id=%s", self.id)
        else:
            self._status = JobStatus.NotStarted
            logger.error("Connection failed: %s", result.error or "unknown error")
            self.close()
            raise OperationalError(result.error or "Failed to connect to server")

        self._is_tracing_channeldata = False

        return result

    def query(
        self,
        sql: str,
        opts: Optional[Union[Dict[str, Any], QueryOptions]] = None,
    ):
        """
        Create a Query object using provided SQL and options. If opts is None,
        the default options defined in Query constructor are used. opts can be a
        dictionary to be converted to QueryOptions, or a QueryOptions object directly.

        Args:
        sql (str): The SQL query string.
        opts (Optional[Union[Dict[str, Any], QueryOptions]]): Additional options
                for the query which can be a dictionary or a QueryOptions object.

        Returns:
        Query: A configured Query object.
        """
        from .query import Query

        if opts is not None and not isinstance(opts, (dict, QueryOptions)):
            raise ValueError("opts must be a dictionary, a QueryOptions object, or None")

        query_options = (
            opts
            if isinstance(opts, QueryOptions)
            else (
                QueryOptions(**opts)
                if opts
                else QueryOptions(isClCommand=False, parameters=None, autoClose=False)
            )
        )

        return Query(job=self, query=sql, opts=query_options)

    @handle_ws_errors
    def query_and_run(
        self, sql: str, opts: Optional[Dict[str, Any]] = None, **kwargs
    ) -> Dict[str, Any]:
        """Create a Query object using provided SQL and options, then run the query.

        Args:
            sql (str): query string
            opts (Optional[Dict[str, Any]], optional): query options. Defaults to None.

        Raises:
            RuntimeError: Failed to run query

        Returns:
            Dict[str, Any]: query results
        """
        try:
            with self.query(sql, opts) as query:
                return query.run(**kwargs)
        except Error:
            raise
        except Exception as e:
            raise RuntimeError(f"Failed to run query: {e}")

    def clcommand(self, cmd: str) -> CLCommandResult:
        """Run a CL command in the SQL job (``cl``)."""
        return self._run_cl_command(cmd, remote=False)

    def rcclcommand(self, cmd: str) -> CLCommandResult:
        """Run a CL command in the remote command job (``rccl``, Mapepire Server v2.5.0+)."""
        return self._run_cl_command(cmd, remote=True)

    @handle_ws_errors
    def _run_cl_command(self, cmd: str, remote: bool) -> CLCommandResult:
        request: BaseRequest = (
            RcclRequest(id=self._get_unique_id("rcclcommand"), cmd=cmd)
            if remote
            else ClRequest(id=self._get_unique_id("clcommand"), cmd=cmd)
        )
        self.send(json.dumps(dataclasses.asdict(request)))
        if self._socket is None:
            raise RuntimeError("SQL Job not connected")
        return CLCommandResult.from_dict(json.loads(self._socket.recv()))  # type: ignore

    @handle_ws_errors
    def get_version(self) -> VersionCheckResult:
        """Get the Mapepire Server version."""
        request = GetVersionRequest(id=self._get_unique_id("getversion"))
        self.send(json.dumps(dataclasses.asdict(request)))
        if self._socket is None:
            raise RuntimeError("SQL Job not connected")
        result = VersionCheckResult.from_dict(json.loads(self._socket.recv()))  # type: ignore
        if not result.success:
            raise OperationalError(result.error or "Failed to get server version")
        return result

    def _accepts_base64(self) -> bool:
        """Whether binary parameters are sent as base64; asks the server once per connection."""
        if self._server_accepts_base64 is None:
            self._server_accepts_base64 = accepts_base64(self.get_version().version)
        return self._server_accepts_base64

    def _date_format(self) -> str:
        """How to write date parameters; asks the server once per connection."""
        if self._server_date_format is None:
            result = self.query_and_run(DATE_FORMAT_QUERY, {"isTerseResults": True})
            self._server_date_format = date_template(result["data"][0][0])
        return self._server_date_format

    def close(self) -> None:
        logger.info("Closing job %s", self.id)
        self._status = JobStatus.Ended
        if self._socket:
            self._socket.close()
