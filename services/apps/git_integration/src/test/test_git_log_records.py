import asyncio
import sys
from unittest.mock import AsyncMock, MagicMock

import pytest

from crowdgit.errors import CommandExecutionError
from crowdgit.models import CloneBatchInfo, Repository
from crowdgit.services.commit.commit_service import CommitService
from crowdgit.services.utils import decode_records, read_command_records, safe_decode

SEPARATOR = CommitService.COMMIT_START_SPLITTER


def _print_bytes_command(payload: bytes, exit_code: int = 0) -> list[str]:
    script = f"import sys; sys.stdout.buffer.write({payload!r}); sys.exit({exit_code})"
    return [sys.executable, "-c", script]


def _whole_output_commits(payload: bytes) -> list[str]:
    raw_commits = safe_decode(payload).strip()
    return [c.strip() for c in raw_commits.split(SEPARATOR) if c.strip()]


async def _record_commits(payload: bytes, read_size: int) -> list[str]:
    records = await read_command_records(
        _print_bytes_command(payload), SEPARATOR.encode(), read_size=read_size
    )
    return [c.strip() for c in decode_records(records) if c.strip()]


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        f"{SEPARATOR}\nbad ".encode() + b"\xe9 byte\n",
        f"{SEPARATOR}\ntruncated multibyte".encode() + "é".encode()[:1],
        f"{SEPARATOR}\nplain\n{SEPARATOR}\nsecond\n".encode(),
        f"{SEPARATOR}\nJean-Noël 🎉\n{SEPARATOR}\n\u00a0spaced\u0085\n".encode(),
    ],
)
@pytest.mark.parametrize("read_size", [1, 3, 1 << 20])
@pytest.mark.asyncio
async def test_records_match_whole_output_decoding(payload, read_size):
    assert await _record_commits(payload, read_size) == _whole_output_commits(payload)


@pytest.mark.asyncio
async def test_invalid_bytes_in_one_commit_do_not_garble_the_others():
    payload = f"{SEPARATOR}\nJosé Núñez\n".encode() + f"{SEPARATOR}\n".encode() + b"caf\xe9"

    assert await _record_commits(payload, 1 << 20) == ["José Núñez", "café"]


@pytest.mark.asyncio
async def test_read_command_records_raises_on_failure():
    with pytest.raises(CommandExecutionError):
        await read_command_records(_print_bytes_command(b"partial", 1), SEPARATOR.encode())


class ChunkFailedError(Exception):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("failing_call", [None, 2])
async def test_commits_are_processed_in_bounded_chunks(failing_call):
    service = CommitService(queue_service=MagicMock())
    service._metrics_context = {"total_commits": 0}
    running = 0
    max_running = 0
    processed: list[str] = []

    async def fake_process_chunk(commit_texts, _batch_info, _repository):
        nonlocal running, max_running
        call_number = service.process_commits_chunk.await_count
        running += 1
        max_running = max(max_running, running)
        await asyncio.sleep(0.01 if call_number == 1 else 0)
        running -= 1
        if call_number == failing_call:
            raise ChunkFailedError()
        processed.extend(commit_texts)

    service.process_commits_chunk = AsyncMock(side_effect=fake_process_chunk)
    commit_count = CommitService.MAX_CHUNK_SIZE * 5 + 7
    raw_commits = ["", *(f"  commit-{index}\n" for index in range(commit_count))]
    run = service._process_activities_from_commits(
        iter(raw_commits),
        CloneBatchInfo(repo_path=".", remote="r", latest_commit_in_repo="a" * 40),
        Repository(id="r", url="r", segment_id="s", integration_id="i"),
    )

    if failing_call is None:
        await run
        assert sorted(processed) == sorted(f"commit-{index}" for index in range(commit_count))
        assert service.process_commits_chunk.await_count == 6
        assert service._metrics_context["total_commits"] == commit_count
    else:
        with pytest.raises(ChunkFailedError):
            await run
        assert service.process_commits_chunk.await_count < 6
        assert processed == [f"commit-{index}" for index in range(CommitService.MAX_CHUNK_SIZE)]
        assert [task for task in asyncio.all_tasks() if task is not asyncio.current_task()] == []
    assert max_running <= CommitService.MAX_CONCURRENT_CHUNKS
