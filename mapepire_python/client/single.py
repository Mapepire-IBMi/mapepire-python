import json
import logging
import os
import re
import shlex
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, List, Optional, Tuple

from pep249 import OperationalError

from ..data_types import ConnectionTechnique

__all__ = ["LocalSingle", "SSHSingle", "install_server"]

logger = logging.getLogger(__name__)

# Bump both together; the digest is listed on the mapepire-server GitHub release asset.
SERVER_VERSION = "2.6.0"
SERVER_SHA256 = "7d6b74c12c97e04d9881aa328ad0b44b3d11f0dff8b05d6a8e7040073f1563ca"
SERVER_JAR = f"mapepire-server-{SERVER_VERSION}.jar"
_SERVER_VERSION_TUPLE = tuple(map(int, SERVER_VERSION.split(".")))
# Committed so installs from a git branch include it; refresh with scripts/download_server.py.
BUNDLED_JAR = Path(__file__).parent.parent / SERVER_JAR

JAVA_PATH = "/QOpenSys/QIBM/ProdData/JavaVM/jdk80/64bit/bin/java"
DEFAULT_SERVER_PATH = "/opt/mapepire/lib/mapepire/mapepire-server.jar"
# Stop PASE and the JVM from converting the JSON stream on stdin/stdout.
IBM_I_ENV = {
    "QIBM_JAVA_STDIO_CONVERT": "N",
    "QIBM_PASE_DESCRIPTOR_STDIO": "B",
    "QIBM_USE_DESCRIPTOR_STDIO": "Y",
    "QIBM_MULTI_THREADED": "Y",
}
JVM_ARGS = ["-Djdbc.db2.restricted.local.connection.only=true", "-Dos400.stdio.convert=N"]


def _server_command(jar: str) -> List[str]:
    return [JAVA_PATH, *JVM_ARGS, "-jar", jar, "--single"]


def _run(client: Any, command: str) -> Tuple[int, str, str]:
    """Run a command over SSH, returning its exit status, stdout and stderr."""
    _, stdout, stderr = client.exec_command(command)
    out, err = stdout.read().decode().strip(), stderr.read().decode().strip()
    return stdout.channel.recv_exit_status(), out, err


def _jar_version(path: str) -> Optional[Tuple[int, ...]]:
    match = re.search(r"mapepire-server-(\d+)\.(\d+)\.(\d+)\.jar$", path)
    return tuple(map(int, match.groups())) if match else None


def install_server(client: Any) -> str:
    """Return a server JAR on the IBM i at least as new as the bundled one, uploading it if needed."""
    _, home, _ = _run(client, "echo $HOME")
    if not home:
        raise OperationalError("Could not resolve $HOME on the server")
    install_dir = f"{home}/.mapepire"
    # Code for i installs to ~/.vscode. Ignore find's exit status: it is 1 when either directory is missing.
    _, found, _ = _run(
        client,
        f"/QOpenSys/usr/bin/find {shlex.quote(install_dir)} {shlex.quote(home + '/.vscode')}"
        " -type f -name 'mapepire-server-*.jar' 2>/dev/null",
    )
    versions = {v: path for path in found.splitlines() if (v := _jar_version(path))}
    if versions and max(versions) >= _SERVER_VERSION_TUPLE:
        return versions[max(versions)]

    remote = f"{install_dir}/{SERVER_JAR}"
    logger.info("Uploading %s to %s", BUNDLED_JAR, remote)
    status, _, err = _run(client, f"mkdir -p {shlex.quote(install_dir)}")
    if status:
        raise OperationalError(f"Could not create {install_dir} on the server: {err}")
    with client.open_sftp() as sftp:
        sftp.put(str(BUNDLED_JAR), remote)
        _, digest, err = _run(client, f"openssl dgst -sha256 {shlex.quote(remote)}")
        if digest.split()[-1:] != [SERVER_SHA256]:
            # Don't leave an unverified JAR for the next connect to pick up.
            sftp.remove(remote)
            raise OperationalError(
                f"Uploaded server JAR failed SHA-256 verification: {digest or err}"
            )
    return remote


class SSHChannel:
    """Line-delimited JSON over the stdin/stdout of a remote ``--single`` server, used like a websocket."""

    def __init__(self, client: Any, command: str) -> None:
        self._stdin, self._stdout, _ = client.exec_command(command)
        self._channel = self._stdout.channel
        self._stderr = b""

    def send(self, content: str) -> None:
        self._stdin.write(content + "\n")
        self._stdin.flush()

    def recv(self) -> str:
        line = self._stdout.readline()
        # Drain stderr so it can't fill the SSH window and stall stdout.
        while self._channel.recv_stderr_ready():
            self._stderr = (self._stderr + self._channel.recv_stderr(4096))[-4096:]
        if not line:
            stderr = self._stderr.decode(errors="replace").strip()
            raise OperationalError(f"Mapepire server exited: {stderr or 'no output'}")
        return line

    def close(self) -> None:
        self._channel.close()


@dataclass
class SSHSingle:
    """Run Mapepire Server in single mode over a connected ``paramiko.SSHClient``, with no daemon.

    ``private_install``: None installs the bundled server to ~/.mapepire unless ``server_path`` is set;
    True also installs it if ``server_path`` is missing; False never installs.
    ``technique``: "cli" uses the native driver, which fails on CCSID 65535 jobs; "tcp" uses jt400.
    """

    client: Any
    server_path: Optional[str] = None
    private_install: Optional[bool] = None
    technique: str = ConnectionTechnique.CLI.value

    def _server_path(self) -> str:
        if self.private_install is False:
            return self.server_path or DEFAULT_SERVER_PATH
        if not self.server_path:
            return install_server(self.client)
        if (
            self.private_install
            and _run(self.client, f"test -f {shlex.quote(self.server_path)}")[0]
        ):
            logger.warning(
                "%s not found on the server, installing the bundled server", self.server_path
            )
            return install_server(self.client)
        return self.server_path

    def connect(self) -> SSHChannel:
        env = [f"{key}={value}" for key, value in IBM_I_ENV.items()]
        command = shlex.join(["exec", "env", *env, *_server_command(self._server_path())])
        logger.info("Starting Mapepire server: %s", command)
        return SSHChannel(self.client, command)


class LocalChannel:
    """Line-delimited JSON over the stdin/stdout of a ``--single`` server started on this IBM i."""

    def __init__(self, command: List[str]) -> None:
        # A file, not a pipe, so a chatty stderr can't fill up and block the server.
        self._stderr = tempfile.TemporaryFile()
        self._process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._stderr,
            env={**os.environ, **IBM_I_ENV},
            encoding="utf-8",
        )

    def send(self, content: str) -> None:
        self._process.stdin.write(content + "\n")
        self._process.stdin.flush()

    def recv(self) -> str:
        line = self._process.stdout.readline()
        if not line:
            self._stderr.seek(0)
            stderr = self._stderr.read()[-4096:].decode(errors="replace").strip()
            raise OperationalError(f"Mapepire server exited: {stderr or 'no output'}")
        return line

    def close(self) -> None:
        # Like mapepire-js: ask the server to exit, and kill it if it hasn't within 2 seconds.
        try:
            self._process.communicate(json.dumps({"id": "exit", "type": "exit"}) + "\n", timeout=2)
        except (ValueError, subprocess.TimeoutExpired):
            self._process.kill()
            self._process.wait()
        self._stderr.close()


@dataclass
class LocalSingle:
    """Run Mapepire Server in single mode as a child process on this IBM i, as the current user.

    No SSH, password or daemon needed. ``technique`` is as for ``SSHSingle``.
    """

    server_path: str = str(BUNDLED_JAR)
    technique: str = ConnectionTechnique.CLI.value

    def connect(self) -> LocalChannel:
        logger.info("Starting Mapepire server: %s", self.server_path)
        return LocalChannel(_server_command(self.server_path))
