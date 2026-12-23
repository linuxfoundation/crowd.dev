import asyncio
import sys
from contextlib import aclosing
from unittest.mock import AsyncMock, MagicMock

import pytest

from crowdgit.errors import CommandExecutionError
from crowdgit.models import CloneBatchInfo, Repository
from crowdgit.services.commit.commit_service import CommitService
from crowdgit.services.utils import stream_command_records

SEPARATOR = b"--SPLIT--"


def _print_bytes_command(payload: bytes, exit_code: int = 0) -> list[str]:
    script = f"import sys; sys.stdout.buffer.write({payload!r}); sys.exit({exit_code})"
    return [sys.executable, "-c", script]


async def _collect(cmd: list[str], read_size: int) -> list[str]:
    async with aclosing(stream_command_records(cmd, SEPARATOR, read_size=read_size)) as records:
        return [record async for record in records]


@pytest.mark.asyncio
@pytest.mark.parametrize("read_size", [1, 4, 1 << 20])
async def test_stream_splits_records_across_reads_and_decodes_each_record(read_size):
    payload = SEPARATOR + "émoji 🎉".encode() + SEPARATOR + b"latin \xe9" + SEPARATOR + b"tail"

    records = await _collect(_print_bytes_command(payload), read_size)

    assert records == ["", "émoji 🎉", "latin é", "tail"]


@pytest.mark.asyncio
async def test_stream_raises_without_yielding_the_truncated_last_record():
    payload = SEPARATOR + b"complete" + SEPARATOR + b"truncat"
    records = []

    with pytest.raises(CommandExecutionError):
        async with aclosing(
            stream_command_records(_print_bytes_command(payload, exit_code=1), SEPARATOR)
        ) as stream:
            async for record in stream:
                records.append(record)

    assert records == ["", "complete"]


@pytest.mark.asyncio
async def test_commits_are_processed_in_bounded_chunks_while_streaming():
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

    async def raw_commits():
        yield ""
        for index in range(commit_count):
            yield f"  commit-{index}\n"

    await service._process_activities_from_commits(
        raw_commits(),
        CloneBatchInfo(repo_path=".", remote="r", latest_commit_in_repo="a" * 40),
        Repository(id="r", url="r", segment_id="s", integration_id="i"),
    )

    assert sorted(processed) == sorted(f"commit-{index}" for index in range(commit_count))
    assert service.process_commits_chunk.await_count == 6
    assert service._metrics_context["total_commits"] == commit_count
    assert max_running <= CommitService.MAX_CONCURRENT_CHUNKS
