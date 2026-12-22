"""Unit tests for SSH single mode and the private install of the server JAR."""

import json
from unittest.mock import MagicMock

import pytest
from pep249 import OperationalError

from mapepire_python import SQLJob, SSHSingle
from mapepire_python.client import ssh_single
from mapepire_python.client.ssh_single import (
    DEFAULT_SERVER_PATH,
    SERVER_JAR,
    SERVER_SHA256,
    SSHChannel,
    install_server,
)
from tests.conftest import MockSocket

HOME = "/home/user"
UPLOADED = f"{HOME}/.mapepire/{SERVER_JAR}"


def fake_client(**outputs):
    """A paramiko-like client; ``outputs[program name]`` is the (exit status, stdout) of a command."""

    def exec_command(command):
        status, out = outputs.get(command.split()[0].rsplit("/", 1)[-1], (0, ""))
        stdout = MagicMock()
        stdout.read.return_value = out.encode()
        stdout.channel.recv_exit_status.return_value = status
        return MagicMock(), stdout, MagicMock(**{"read.return_value": b""})

    return MagicMock(**{"exec_command.side_effect": exec_command})


@pytest.mark.parametrize(
    "found, expected",
    [
        ("", UPLOADED),
        (f"{HOME}/.vscode/mapepire-server-2.5.9.jar", UPLOADED),
        (f"{HOME}/.vscode/mapepire-server-2.6.0.jar", f"{HOME}/.vscode/mapepire-server-2.6.0.jar"),
        (
            f"{HOME}/.mapepire/mapepire-server-2.10.0.jar\n{HOME}/.vscode/mapepire-server-9.jar",
            f"{HOME}/.mapepire/mapepire-server-2.10.0.jar",
        ),
    ],
)
def test_install_server(found, expected):
    # find exits 1 when ~/.mapepire or ~/.vscode doesn't exist, but its output still counts.
    digest = f"SHA2-256({UPLOADED})= {SERVER_SHA256}"
    client = fake_client(echo=(0, HOME), find=(1, found), openssl=(0, digest))
    assert install_server(client) == expected


def test_install_server_removes_unverified_jar():
    client = fake_client(echo=(0, HOME), openssl=(0, "SHA2-256(x)= bad"))
    with pytest.raises(OperationalError, match="SHA-256"):
        install_server(client)
    client.open_sftp.return_value.__enter__.return_value.remove.assert_called_once_with(UPLOADED)


@pytest.mark.parametrize(
    "server_path, private_install, exists, expected",
    [
        (None, None, False, "installed"),
        ("/my.jar", None, False, "/my.jar"),
        ("/my.jar", True, True, "/my.jar"),
        ("/my.jar", True, False, "installed"),
        (None, False, False, DEFAULT_SERVER_PATH),
    ],
)
def test_server_path(monkeypatch, server_path, private_install, exists, expected):
    monkeypatch.setattr(ssh_single, "install_server", lambda client: "installed")
    ssh = SSHSingle(fake_client(test=(0 if exists else 1, "")), server_path, private_install)
    assert ssh._server_path() == expected


def test_connect_starts_single_mode():
    client = fake_client()
    SSHSingle(client, "/my jar.jar", private_install=False).connect()
    assert client.exec_command.call_args[0][0].endswith(" -jar '/my jar.jar' --single")


def test_recv_raises_with_stderr_when_server_exits():
    stdout = MagicMock(**{"readline.return_value": ""})
    stdout.channel.recv_stderr_ready.side_effect = [True, False]
    stdout.channel.recv_stderr.return_value = b"java: not found"
    client = MagicMock(**{"exec_command.return_value": (MagicMock(), stdout, MagicMock())})
    with pytest.raises(OperationalError, match="java: not found"):
        SSHChannel(client, "java").recv()


@pytest.mark.parametrize("kwargs, technique", [({}, "cli"), ({"technique": "tcp"}, "tcp")])
def test_sql_job_sends_technique(monkeypatch, kwargs, technique):
    socket = MockSocket([json.dumps({"id": "1", "success": True, "job": "1/QUSER/QZDASOINIT"})])
    monkeypatch.setattr(SSHSingle, "connect", lambda self: socket)
    SQLJob().connect(SSHSingle(MagicMock(), **kwargs))
    assert json.loads(socket.sent[0])["technique"] == technique
