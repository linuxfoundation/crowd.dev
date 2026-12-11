import subprocess

import pytest

from crowdgit.errors import CommandExecutionError, ValidationError
from crowdgit.models import Repository
from crowdgit.services import utils
from crowdgit.services.clone import clone_service as clone_module
from crowdgit.services.clone.clone_service import CloneService, fetch_refspec
from crowdgit.services.utils import (
    get_remote_default_branch,
    run_shell_command,
    validate_remote_url,
)


@pytest.mark.parametrize(
    "remote",
    [
        "https://github.com/linuxfoundation/crowd.dev",
        "http://gerrit.example.org/r/project",
        "git://git.ghostscript.com/mupdf",
    ],
)
def test_validate_remote_url_accepts_supported_remotes(remote):
    validate_remote_url(remote)


@pytest.mark.parametrize(
    "remote",
    [
        "--option=value",
        "-x",
        "/srv/repos/project",
        "file:///srv/repos/project",
        "ssh://git@example.org/project",
        "ext::anything",
        "https://",
        " https://github.com/linuxfoundation/crowd.dev",
        "https:example.org/org/repo",
        "https:///example.org/org/repo",
        "https://[broken/org/repo",
        "https://example.org\\@/org/repo",
        "https://example.org/org\\repo",
        "https://example.org/org/re po",
        "",
    ],
)
def test_validate_remote_url_rejects_unsupported_remotes(remote):
    with pytest.raises(ValidationError):
        validate_remote_url(remote)


@pytest.mark.parametrize(
    ("branch", "refspec"),
    [
        ("main", "refs/heads/main"),
        ("release/1.x", "refs/heads/release/1.x"),
        ("-x", "refs/heads/-x"),
        ("*", "*"),
    ],
)
def test_fetch_refspec_fully_qualifies_branch_names(branch, refspec):
    assert fetch_refspec(branch) == refspec


@pytest.mark.asyncio
async def test_get_remote_default_branch_passes_the_remote_after_end_of_options(monkeypatch):
    commands = []

    async def fake_run_shell_command(cmd, **kwargs):
        commands.append(cmd)
        return "ref: refs/heads/main\tHEAD\nabc123\tHEAD\n"

    monkeypatch.setattr(utils, "run_shell_command", fake_run_shell_command)

    assert await get_remote_default_branch("https://example.org/project") == "main"
    assert commands == [
        ["git", "ls-remote", "--symref", "--", "https://example.org/project", "HEAD"]
    ]


@pytest.mark.asyncio
async def test_git_commands_only_use_allowed_transports(tmp_path):
    source = tmp_path / "source"
    subprocess.run(["git", "init", "-q", str(source)], check=True)

    with pytest.raises(CommandExecutionError, match="transport 'file' not allowed"):
        await run_shell_command(["git", "ls-remote", "--", f"file://{source}", "HEAD"])


@pytest.mark.asyncio
async def test_clone_rejects_an_unsupported_remote_before_running_any_command(monkeypatch):
    commands = []

    async def fake_run_shell_command(cmd, **kwargs):
        commands.append(cmd)
        return ""

    async def fake_save_service_execution(execution):
        return None

    monkeypatch.setattr(clone_module, "run_shell_command", fake_run_shell_command)
    monkeypatch.setattr(utils, "run_shell_command", fake_run_shell_command)
    monkeypatch.setattr(clone_module, "save_service_execution", fake_save_service_execution)

    repository = Repository(id="repo-1", url="--option=value")

    with pytest.raises(ValidationError):
        async for _ in CloneService().clone_batches_generator(repository):
            pass

    assert commands == []


@pytest.mark.asyncio
async def test_clone_records_a_malformed_remote_as_a_validation_failure(monkeypatch):
    executions = []

    async def fake_save_service_execution(execution):
        executions.append(execution)

    monkeypatch.setattr(clone_module, "save_service_execution", fake_save_service_execution)

    with pytest.raises(ValidationError):
        async for _ in CloneService().clone_batches_generator(
            Repository(id="repo-1", url="https://[broken/org/repo")
        ):
            pass

    assert [e.error_code for e in executions] == ["validation"]
