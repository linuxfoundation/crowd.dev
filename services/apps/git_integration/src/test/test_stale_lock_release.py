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
    ("released", "alerted"),
    [
        ([{"url": STUCK_URL, "state": "stuck"}, {"url": "other", "state": "failed"}], [STUCK_URL]),
        ([{"url": "other", "state": "pending"}], None),
        (RuntimeError("database down"), None),
    ],
)
async def test_worker_releases_then_always_looks_for_a_repository(
    worker, monkeypatch, released, alerted
):
    release = AsyncMock(side_effect=[released])
    acquire = AsyncMock(return_value=None)
    alert = AsyncMock()
    monkeypatch.setattr(repository_worker, "release_stale_repos", release)
    monkeypatch.setattr(repository_worker, "acquire_repo_for_processing", acquire)
    monkeypatch.setattr(repository_worker, "alert_stuck_repositories", alert)

    await worker._process_repositories()

    acquire.assert_awaited_once()
    if alerted:
        alert.assert_awaited_once_with(alerted)
    else:
        alert.assert_not_awaited()


@pytest.mark.asyncio
async def test_alert_names_the_repository_and_never_raises_or_logs_the_webhook(monkeypatch):
    post = MagicMock(side_effect=ConnectionError(WEBHOOK_URL))
    log = MagicMock()
    monkeypatch.setattr(slack, "CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL", WEBHOOK_URL)
    monkeypatch.setattr(slack.requests, "post", post)
    monkeypatch.setattr(slack, "logger", log)

    await slack.alert_stuck_repositories([STUCK_URL])

    text = post.call_args.kwargs["json"]["text"]
    assert STUCK_URL in text
    assert "url = '&lt;url&gt;'" in text
    message = log.error.call_args.args[0]
    assert STUCK_URL in message
    assert WEBHOOK_URL not in message
