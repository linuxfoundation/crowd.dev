import asyncio
import sys
from unittest.mock import AsyncMock, MagicMock

import pytest

from crowdgit.errors import CommandExecutionError
from crowdgit.models import CloneBatchInfo, Repository
from crowdgit.services.commit.commit_service import CommitService
from crowdgit.services.utils import (
    detect_file_encoding,
    read_file_records,
    safe_decode,
    write_command_output,
)

SEPARATOR = CommitService.COMMIT_START_SPLITTER


def _print_bytes_command(payload: bytes, exit_code: int = 0) -> list[str]:
    script = f"import sys; sys.stdout.buffer.write({payload!r}); sys.exit({exit_code})"
    return [sys.executable, "-c", script]


def _whole_output_commits(payload: bytes) -> list[str]:
    raw_commits = safe_decode(payload).strip()
    return [c.strip() for c in raw_commits.split(SEPARATOR) if c.strip()]


def _file_commits(path: str, read_size: int) -> list[str]:
    encoding = detect_file_encoding(path, read_size=read_size)
    records = read_file_records(path, SEPARATOR.encode(), encoding, read_size=read_size)
    return [c.strip() for c in records if c.strip()]


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        f"{SEPARATOR}\nplain\n{SEPARATOR}\nsecond\n".encode(),
        f"{SEPARATOR}\nJean-Noël 🎉\n{SEPARATOR}\n\u00a0spaced\u0085\n".encode(),
        f"{SEPARATOR}\nJean-Noël\n{SEPARATOR}\nbad \xe9 byte \x85\n".encode() + b"\xff",
        f"{SEPARATOR}\ntruncated multibyte".encode() + "é".encode()[:1],
    ],
)
@pytest.mark.parametrize("read_size", [1, 3, 1 << 20])
@pytest.mark.asyncio
async def test_file_records_match_whole_output_decoding(tmp_path, payload, read_size):
    log_path = tmp_path / "git.log"
    await write_command_output(_print_bytes_command(payload), str(log_path))

    assert _file_commits(str(log_path), read_size) == _whole_output_commits(payload)


@pytest.mark.asyncio
async def test_write_command_output_raises_on_failure(tmp_path):
    with pytest.raises(CommandExecutionError):
        await write_command_output(_print_bytes_command(b"partial", 1), str(tmp_path / "git.log"))


@pytest.mark.asyncio
async def test_commits_are_processed_in_bounded_chunks():
    service = CommitService(queue_service=MagicMock())
    service._metrics_context = {"total_commits": 0}
    running = 0
    max_running = 0
    processed: list[str] = []

    async def fake_process_chunk(commit_texts, _batch_info, _repository):
        nonlocal running, max_running
        running += 1
        max_running = max(max_running, running)
        await asyncio.sleep(0)
        processed.extend(commit_texts)
        running -= 1

    service.process_commits_chunk = AsyncMock(side_effect=fake_process_chunk)
    commit_count = CommitService.MAX_CHUNK_SIZE * 5 + 7
    raw_commits = ["", *(f"  commit-{index}\n" for index in range(commit_count))]

    await service._process_activities_from_commits(
        iter(raw_commits),
        CloneBatchInfo(repo_path=".", remote="r", latest_commit_in_repo="a" * 40),
        Repository(id="r", url="r", segment_id="s", integration_id="i"),
    )

    assert sorted(processed) == sorted(f"commit-{index}" for index in range(commit_count))
    assert service.process_commits_chunk.await_count == 6
    assert service._metrics_context["total_commits"] == commit_count
    assert max_running <= CommitService.MAX_CONCURRENT_CHUNKS
