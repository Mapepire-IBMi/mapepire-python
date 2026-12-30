# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased
- fix: **breaking:** PEP 249 connections (sync and async) open with autocommit off, so `rollback()` works and changes need `commit()` (leaving a `with connect(...)` block still commits); add `Connection.autocommit` and `AsyncConnection.set_autocommit()`; leaving a cursor's `with` block no longer commits. Changing a table that isn't journaled now fails with `SQL7008` unless autocommit is on; pass `opts={"auto commit": "true"}` to keep the old behavior
- fix: **breaking:** an `AsyncConnection` whose connection dropped raises `OperationalError` instead of silently reconnecting, which would lose uncommitted work; open a new connection instead

## [v2.1.0](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v2.1.0) - 2026-12-21
- fix: `Decimal`, `date`, `time`, `datetime`, `bool` and `bytes`/`bytearray`/`memoryview` parameters can be bound (binary as base64 on Mapepire Server 2.4.0+, hex on older servers; dates in the connection's date format), and unsupported types raise `ProgrammingError` instead of `TypeError`; add `get_version()` to `SQLJob`, `PoolJob` and `AsyncSQLJob`
- chore(deps): drop Python 3.10 (end of life) and require Python 3.11+, so `filelock` can be upgraded past its security advisories (fixed in 4.3.0, which requires Python 3.11)

## [v2.0.1](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v2.0.1) - 2026-12-01
- fix: responses over 1 MiB (large `fetchall()`, wide rows) no longer close the websocket with `1009 (message too big)`: the websocket message limit is raised to 50 MiB, the sync and async cursors fetch at most `max_fetch_size` (1,000) rows per request, and the async client raises `OperationalError` instead of `DatabaseError`/`Exception` when used after the connection drops
- fix: connection failures (rejected sign-on, unreachable host, TLS/handshake errors, timeouts) and dropped connections raise `OperationalError`, chaining the original error, instead of a bare `Exception` or raw socket/`websockets` errors; async requests in flight when the server closes the connection now fail instead of hanging or being cancelled
- fix: SQL errors raise the PEP 249 class matching their SQLSTATE (e.g. `IntegrityError` for `23505`) instead of plain `DatabaseError`, and expose `sqlstate`/`sql_rc`; the async cursor and CL commands now do the same
- fix: PEP 249 cursors (sync and async) request terse rows, so result sets with duplicate column names (e.g. `SELECT a.ID, b.ID ...`) return every column's value instead of repeating the last one; `Query.prepare_sql_execute()` now forwards `isTerseResults`

## [v2.0.0](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v2.0.0) - 2026-10-23
- chore(deps): bump `black` to `>=26.10.0`, `virtualenv` to `>=21.15.0`, and add `filelock>=4.0.0`
- fix: mark CL command results as done, since Mapepire Server v2.5.0+ omits `is_done`
- feat: support the `rccl` request type (Mapepire Server v2.5.0+), which runs a CL command in the remote command job instead of the SQL job, via `QueryOptions(isRemoteClCommand=True)`; add `clcommand()`/`rcclcommand()` to `SQLJob`, `PoolJob` and `AsyncSQLJob`, matching mapepire-js
- fix: PEP 249 `Cursor.execute()` now sends a CL request when `isClCommand`/`isRemoteClCommand` is passed instead of running the command as SQL; a failed command raises `DatabaseError`
- add `CLMessage` and `CLCommandResult.data` for the CL message format of Mapepire Server v2.5.0+; `JobLogEntry` and `CLCommandResult.joblog` are deprecated
- fix: `Query.prepare_sql_execute()` sends CL commands as `cl`/`rccl` requests instead of SQL
## [v1.0.1](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v1.0.1) - 2026-10-13
- fix: sync PEP 249 `Cursor` now buffers rows, so `fetchmany()`/`fetchall()`/`fetchone()` return `[]`/`None` once a result set is exhausted instead of raising, and iterating a cursor fetches 100 rows per round trip instead of one
- chore(deps): bump `cryptography` from 48.0.1 to 50.0.0 in `uv.lock`
- chore(deps): bump `urllib3` from 2.7.0 to 2.8.0 in `uv.lock`
- ci: add `contents: read` permissions to `changelog.yml` workflow

## [v1.0.0](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v1.0.0) - 2026-09-21
- fix: add fallback handling for `ServerTraceDest` to support `"unknown"` values and file paths returned by Mapepire Server v2.4.1+

## [v0.3.1](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.3.1) - 2026-09-09
- fix: move `gssapi`/`pywin32` back out of core runtime dependencies into an optional `kerberos` extra (`pip install mapepire-python[kerberos]`), and make the `import gssapi`/`import sspi` in `KerberosTokenProvider` lazy — only triggered when a Kerberos token is actually requested. Plain `pip install mapepire-python` no longer requires `krb5-config`/`libkrb5-dev` at build time or `gssapi` at import time for callers who don't use Kerberos auth; `KerberosTokenProvider.get_token()` raises a clear `ImportError` pointing at the extra if it's missing
- ci: drop the `libkrb5-dev` apt install from the `setup-venv` action — no longer needed now that `gssapi` isn't in the `dev` extra
- fix: declare `gssapi` (Linux/macOS) and `pywin32` (Windows) as runtime dependencies instead of dev-only extras, so Kerberos auth works out of the box without a separate `pip install gssapi` — Windows SSPI support still requires `pywin32`'s `sspi` module even though native Windows headers are present, and macOS ships its own GSSAPI/Kerberos framework and headers so no `brew install krb5` is needed there; Linux still needs `krb5-config`/dev headers (e.g. `libkrb5-dev`) available at install time to build `gssapi`
- ci: install only `twine`/`packaging` in the release job instead of the full `.[dev]` extra, so it no longer compiles `gssapi` (avoids the `krb5-config: not found` build failure on the release runner)
- ci: bump `actions/checkout` v6→v7, `actions/setup-python` v6→v7, `actions/cache` v5→v6 
- widen `mypy` requirement to `>=1.0,<2.4` and `isort` requirement to `>=5.12,<8.1`; regenerate `uv.lock` including `cryptography` 48.0.0→48.0.1 
- fix: pin `ruff>=0.15,<0.16` — it was previously unconstrained, and `ruff` 0.16.0 (released after `uv.lock` was last generated) expanded its default enabled rules, breaking the Lint job with 395 new findings on a fresh, uncached `pip install -e .[dev]`
- added unit testing for kerberos

## [v0.3.0](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.3.0) - 2026-06-29
- ci: update GitHub Actions to current majors — `actions/checkout` v3/v4→v6, `actions/setup-python` v5→v6, `actions/upload-artifact` v4→v7, `actions/download-artifact` v4→v8, `softprops/action-gh-release` v2→v3 (consolidates Dependabot PRs #105–#109)
- perf(pool): parallel pool init/teardown and load-aware connection fan-out so concurrent queries spread across all connections instead of serializing onto one; switch async response routing from `pyee` to a `dict[str, Future]` (O(1) routing, accurate in-flight accounting) and drop the `pyee` dependency (#115)
- remove outdated Sphinx/ReadTheDocs documentation (superseded by https://mapepire-ibmi.github.io)
- patch dependency security vulnerabilities by regenerating `uv.lock` (urllib3, cryptography, requests, idna, wheel, virtualenv, filelock, marshmallow, python-dotenv, pytest, black, pygments; tornado dropped with the docs toolchain)
- correct declared `requires-python` to `>=3.10` to match the supported Python versions
- fix: do not force a connection in `SQLJob.__enter__` / `AsyncSQLJob.__aenter__` when no credentials are provided, restoring the `with SQLJob() as job: job.connect(creds)` pattern (regression from #111)
- add TLS support
- enable server certificate verification by default
- enable Kerberos authentication
- adopt official Mapepire protocol types using dataclasses (#96)
- Native async support for PEP 249 interface (replace to_thread wrapper) #95
- Improve public API surface and top-level exports #94
- Fix PEP 249 compliance: cursor.description and result types #91
- Add structured logging across the codebase #90
- Add unit test infrastructure with WebSocket mocking #92

## [v0.2.0](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.2.0) - 2024-11-26
- replace `websocket-client` with `websockets`
- add support for permessage deflate (RFC 7692)
- improve error handling

## [v0.1.8](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.8) - 2024-11-11
- bump minimum python version to 3.10

- fix tests
- remove python 3.9 tests

## [v0.1.7](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.7) - 2024-09-16

## [v0.1.6](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.6) - 2024-09-16
- Add PEP 249 support
- add pep249abc dependency
- add support for config.ini file for connection details
- update min Python version to 3.10


## [v0.1.5](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.5) - 2024-08-30
- add cl tests
- add query manager

## TP1
- Add query manager
- Add async support for pooling
- Add context managers for SQLJob and PoolJob
- update docs and usage

## [v0.1.4](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.4) - 2024-08-23

## [v0.1.3](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.3) - 2024-08-23

## [v0.1.4] - 2025-08-09
Rename references from python_wsdb and python-wsdb to mapepire_python and mapepire-python

## [v0.1.3] - 2025-08-02
Add workflow to run test suite on PR's
Update requirements-dev.txt to include isort, black, ruff, mypy

## [v0.1.2](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.2) - 2024-04-22

## [v0.1.1](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.1) - 2024-04-19

## [v0.1.0](https://github.com/Mapepire-IBMi/mapepire-python/releases/tag/v0.1.0) - 2024-04-19
Add initial release

## [0.1.2] 
### Added 
- pre-commit hooks
- repo formatting
- PEP PEP 563 style annotations
