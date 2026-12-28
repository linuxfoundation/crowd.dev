from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest

from crowdgit.services import slack
from crowdgit.worker import repository_worker
from crowdgit.worker.repository_worker import RepositoryWorker

STUCK_URL = "https://github.com/acme/stuck"
WEBHOOK_URL = "https://hooks.example.com/secret"


@pytest.fixture
def worker():
    services = [
        "clone_service",
        "commit_service",
        "software_value_service",
        "vulnerability_scanner_service",
        "maintainer_service",
        "affiliation_service",
        "license_service",
        "queue_service",
    ]
    return RepositoryWorker(**{name: MagicMock() for name in services})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "released",
    [[{"url": "other", "state": "failed"}], [], RuntimeError("database down")],
)
async def test_worker_releases_alerts_then_always_looks_for_a_repository(
    worker, monkeypatch, released
):
    acquire = AsyncMock(return_value=None)
    alert = AsyncMock()
    monkeypatch.setattr(
        repository_worker, "release_stale_repos", AsyncMock(side_effect=[released])
    )
    monkeypatch.setattr(repository_worker, "acquire_repo_for_processing", acquire)
    monkeypatch.setattr(repository_worker, "alert_stuck_repositories", alert)

    await worker._process_repositories()

    acquire.assert_awaited_once()
    assert alert.await_count == (0 if isinstance(released, Exception) else 1)


def claims(monkeypatch, *batches):
    committed = []
    pending = list(batches)

    @asynccontextmanager
    async def claim(limit):
        urls = pending.pop(0) if pending else []
        yield urls
        committed.append(urls)

    monkeypatch.setattr(slack, "claim_unalerted_stuck_repos", claim)
    monkeypatch.setattr(slack, "_next_attempt_at", 0.0)
    return committed


@pytest.mark.asyncio
async def test_alert_names_the_repository_and_never_raises_or_logs_the_webhook(monkeypatch):
    committed = claims(monkeypatch, [STUCK_URL])
    post = MagicMock(side_effect=ConnectionError(WEBHOOK_URL))
    log = MagicMock()
    monkeypatch.setattr(slack, "CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL", WEBHOOK_URL)
    monkeypatch.setattr(slack.requests, "post", post)
    monkeypatch.setattr(slack, "logger", log)

    await slack.alert_stuck_repositories()

    text = post.call_args.kwargs["json"]["text"]
    assert STUCK_URL in text
    assert "url = '&lt;url&gt;'" in text
    assert committed == []
    assert WEBHOOK_URL not in log.error.call_args.args[0]


@pytest.mark.asyncio
async def test_alert_without_a_webhook_logs_which_setting_is_missing_and_retries_later(
    monkeypatch,
):
    committed = claims(monkeypatch, [STUCK_URL], [STUCK_URL])
    log = MagicMock()
    monkeypatch.setattr(slack, "CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL", None)
    monkeypatch.setattr(slack, "logger", log)

    await slack.alert_stuck_repositories()
    await slack.alert_stuck_repositories()

    message = log.error.call_args.args[0]
    assert STUCK_URL in message
    assert "CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL is not set" in message
    assert (log.error.call_count, committed) == (1, [])
