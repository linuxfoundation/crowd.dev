import asyncio
import time
from html import escape

import requests

from crowdgit.database.crud import claim_unalerted_stuck_repos
from crowdgit.logger import logger
from crowdgit.settings import (
    CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL,
    MAX_STALE_LOCK_RELEASES,
    STALE_LOCK_TIMEOUT_HOURS,
)

SLACK_TIMEOUT_SEC = 10
ALERT_BATCH_SIZE = 50
ALERT_RETRY_INTERVAL_SEC = 15 * 60
RESUME_SQL = (
    """UPDATE git."repositoryProcessing" SET state = 'pending', "updatedAt" = NOW() """
    """WHERE state = 'stuck' AND "repositoryId" = """
    """(SELECT id FROM public.repositories WHERE url = '<url>')"""
)

_next_attempt_at = 0.0


def _stuck_message(urls: list[str]) -> str:
    return "\n".join(
        [
            f"*git-integration: {len(urls)} stuck*",
            f"Runs of these repositories never finished within {STALE_LOCK_TIMEOUT_HOURS} hours, "
            f"after {MAX_STALE_LOCK_RELEASES} automatic releases. They are no longer processed.",
            *(f"• {escape(url, quote=False)}" for url in urls),
            "Find out why the runs never finish, then resume each repository:",
            f"`{escape(RESUME_SQL, quote=False)}`",
        ]
    )


async def _post(text: str) -> None:
    response = await asyncio.to_thread(
        requests.post,
        CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL,
        json={"text": text},
        timeout=SLACK_TIMEOUT_SEC,
    )
    response.raise_for_status()


class _WebhookNotSetError(Exception):
    pass


async def alert_stuck_repositories() -> None:
    global _next_attempt_at
    if time.monotonic() < _next_attempt_at:
        return
    try:
        while True:
            async with claim_unalerted_stuck_repos(ALERT_BATCH_SIZE) as urls:
                if not urls:
                    return
                if not CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL:
                    logger.error(
                        f"No Slack alert for stuck repositories {urls}: "
                        "CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL is not set"
                    )
                    raise _WebhookNotSetError()
                await _post(_stuck_message(urls))
    except _WebhookNotSetError:
        _next_attempt_at = time.monotonic() + ALERT_RETRY_INTERVAL_SEC
    except Exception as e:
        _next_attempt_at = time.monotonic() + ALERT_RETRY_INTERVAL_SEC
        # requests errors carry the webhook URL, which is a secret
        logger.error(f"Slack alert for stuck repositories failed: {type(e).__name__}")
