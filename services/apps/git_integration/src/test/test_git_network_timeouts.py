import asyncio
import contextlib
import os
import time

import pytest

from crowdgit.errors import CommandExecutionError, CommandTimeoutError
from crowdgit.models import Repository
from crowdgit.services import utils
from crowdgit.services.clone import clone_service as clone_module
from crowdgit.services.clone.clone_service import CloneService
from crowdgit.services.utils import get_remote_default_branch, run_shell_command

GUARD_SEC = 30


async def never_respond(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    await reader.read()
    writer.close()


async def trickle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    await reader.readuntil(b"\r\n\r\n")
    writer.write(
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: application/x-git-upload-pack-advertisement\r\n"
        b"Content-Length: 100000\r\n\r\n"
    )
    with contextlib.suppress(ConnectionError):
        while not reader.at_eof():
            writer.write(b"0")
            await writer.drain()
            await asyncio.sleep(0.2)
    writer.close()


@contextlib.asynccontextmanager
async def serve(handler):
    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}/org/repo"
    finally:
        server.close()


@pytest.mark.asyncio
async def test_ls_remote_gives_up_on_a_remote_that_never_responds(monkeypatch):
    monkeypatch.setattr(utils, "GIT_LS_REMOTE_TIMEOUT_SEC", 1)

    async with serve(never_respond) as remote:
        started = time.monotonic()
        with pytest.raises(CommandTimeoutError):
            await asyncio.wait_for(get_remote_default_branch(remote), GUARD_SEC)

    assert time.monotonic() - started < 5


@pytest.mark.asyncio
async def test_clone_gives_up_on_a_remote_that_never_responds(monkeypatch, tmp_path):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setattr(utils, "GIT_LS_REMOTE_TIMEOUT_SEC", 1)
    monkeypatch.setattr(clone_module, "GIT_TRANSFER_TIMEOUT_SEC", 1)

    executions = []
    temp_dirs = []
    real_mkdtemp = clone_module.tempfile.mkdtemp

    async def fake_save_service_execution(execution):
        executions.append(execution)

    def recording_mkdtemp(*args, **kwargs):
        path = real_mkdtemp(*args, dir=tmp_path, **kwargs)
        temp_dirs.append(path)
        return path

    monkeypatch.setattr(clone_module, "save_service_execution", fake_save_service_execution)
    monkeypatch.setattr(clone_module.tempfile, "mkdtemp", recording_mkdtemp)

    async def clone_all(remote: str) -> None:
        async for _ in CloneService().clone_batches_generator(Repository(id="repo-1", url=remote)):
            pass

    async with serve(never_respond) as remote:
        started = time.monotonic()
        with pytest.raises(CommandTimeoutError):
            await asyncio.wait_for(clone_all(remote), GUARD_SEC)

    assert time.monotonic() - started < 10
    assert [e.error_code for e in executions] == ["shell-command-timeout"]
    assert temp_dirs and not any(os.path.exists(path) for path in temp_dirs)


@pytest.mark.asyncio
async def test_transfers_abort_when_the_remote_sends_below_the_minimum_rate(monkeypatch):
    monkeypatch.setitem(utils.GIT_ENV_OVERRIDES, "GIT_HTTP_LOW_SPEED_TIME", "2")

    async with serve(trickle) as remote:
        with pytest.raises(CommandExecutionError, match="too slow"):
            await asyncio.wait_for(
                run_shell_command(["git", "ls-remote", "--", remote, "HEAD"]), GUARD_SEC
            )
