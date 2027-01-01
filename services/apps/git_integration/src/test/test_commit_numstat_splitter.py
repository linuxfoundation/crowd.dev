from unittest.mock import AsyncMock, MagicMock, patch

import orjson
import pytest

from crowdgit.models import CloneBatchInfo, Repository
from crowdgit.services.commit.commit_service import CommitService

from .fixtures.build_test_repo import create_commit, initialize_repo


def _make_service() -> tuple[CommitService, MagicMock]:
    queue_service = MagicMock()
    queue_service.send_batch_activities = AsyncMock()
    service = CommitService(queue_service=queue_service)
    service._metrics_context = {
        "total_commits": 0,
        "processed_commits": 0,
        "bad_commits": 0,
        "skipped_activities": 0,
        "total_activities": 0,
    }
    return service, queue_service


def _make_repo_and_batch() -> tuple[Repository, CloneBatchInfo]:
    repository = Repository(
        id="repo-1",
        url="https://github.com/example/repo",
        segment_id="seg-1",
        integration_id="int-1",
        re_onboarding_count=0,
    )
    batch_info = CloneBatchInfo(
        repo_path=".",
        remote="https://github.com/example/repo",
        latest_commit_in_repo="a" * 40,
        clone_with_batches=False,
    )
    return repository, batch_info


@pytest.mark.asyncio
async def test_git_log_preserves_commit_marker_in_message(tmp_path):
    service, _ = _make_service()
    repository, batch_info = _make_repo_and_batch()
    batch_info.repo_path = str(tmp_path / "repo")
    initialize_repo(batch_info.repo_path)

    messages = ["First", "Document the parser\n\nUse ---CROWD_COMMIT_START--- here.", "Last"]
    for message in messages:
        create_commit(
            batch_info.repo_path,
            {
                "author": {"name": "Alice", "email": "alice@example.com"},
                "message": message,
                "files": [{"path": "notes.txt", "content": message + "\n"}],
            },
        )

    raw_commits = await service._execute_git_log(batch_info.repo_path, clone_with_batches=False)
    with patch("crowdgit.services.commit.commit_service.batch_insert_activities") as insert:
        await service._process_activities_from_commits(raw_commits, batch_info, repository)

    activities = [orjson.loads(row[2])["data"] for row in insert.await_args.args[0]]
    assert [activity["body"] for activity in activities] == messages[::-1]
    assert activities[1]["attributes"]["insertions"] == 3
    assert activities[1]["attributes"]["deletions"] == 1
    assert service._metrics_context["total_commits"] == 3
    assert service._metrics_context["processed_commits"] == 3
    assert service._metrics_context["bad_commits"] == 0


@pytest.mark.asyncio
async def test_process_commits_chunk_handles_numstat_splitter_in_message():
    service, queue_service = _make_service()
    repository, batch_info = _make_repo_and_batch()

    body_with_marker = f"Fix parser handling for {CommitService.NUMSTAT_SPLITTER} in commit bodies"
    raw_commit = "\n".join(
        [
            "a" * 40,
            "2026-01-01T00:00:00+00:00",
            "Alice",
            "alice@example.com",
            "2026-01-01T00:00:00+00:00",
            "Alice",
            "alice@example.com",
            "",
            "",
            body_with_marker,
            CommitService.NUMSTAT_SPLITTER,
            "3\t1\tsrc/parser.py",
            "",
        ]
    )

    with patch(
        "crowdgit.services.commit.commit_service.batch_insert_activities",
        new_callable=AsyncMock,
    ) as mock_insert:
        await service.process_commits_chunk([raw_commit], batch_info, repository)

    mock_insert.assert_awaited_once()
    queue_service.send_batch_activities.assert_awaited_once()
    inserted_rows = mock_insert.await_args.args[0]
    assert len(inserted_rows) == 1
    activity = orjson.loads(inserted_rows[0][2])["data"]
    assert body_with_marker in activity["body"]
    assert activity["attributes"]["insertions"] == 3
    assert activity["attributes"]["deletions"] == 1
    assert service._metrics_context["processed_commits"] == 1
    assert service._metrics_context["bad_commits"] == 0


@pytest.mark.asyncio
async def test_process_commits_chunk_skips_commit_missing_numstat_splitter():
    service, queue_service = _make_service()
    repository, batch_info = _make_repo_and_batch()

    truncated_commit = "\n".join(
        [
            "a" * 40,
            "2026-01-01T00:00:00+00:00",
            "Alice",
            "alice@example.com",
        ]
    )

    with patch(
        "crowdgit.services.commit.commit_service.batch_insert_activities",
        new_callable=AsyncMock,
    ) as mock_insert:
        await service.process_commits_chunk([truncated_commit], batch_info, repository)

    mock_insert.assert_not_awaited()
    queue_service.send_batch_activities.assert_not_awaited()
    assert service._metrics_context["processed_commits"] == 0
    assert service._metrics_context["bad_commits"] == 1
