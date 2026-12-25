import asyncio
from html import escape

import requests

from crowdgit.logger import logger
from crowdgit.settings import (
    CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL,
    MAX_STALE_LOCK_RELEASES,
    STALE_LOCK_TIMEOUT_HOURS,
)

SLACK_TIMEOUT_SEC = 10
RESUME_SQL = (
    """UPDATE git."repositoryProcessing" SET state = 'pending', "updatedAt" = NOW() """
    """WHERE state = 'stuck' AND "repositoryId" = """
    """(SELECT id FROM public.repositories WHERE url = '<url>')"""
)


async def alert_stuck_repositories(urls: list[str]) -> None:
    lines = [
        f"*git-integration: {len(urls)} stuck*",
        f"Runs of these repositories never finished within {STALE_LOCK_TIMEOUT_HOURS} hours, "
        f"after {MAX_STALE_LOCK_RELEASES} automatic releases. They are no longer processed.",
        *(f"• {escape(url, quote=False)}" for url in urls),
        "Find out why the runs never finish, then resume each repository:",
        f"`{escape(RESUME_SQL, quote=False)}`",
    ]
    try:
        if not CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL:
            raise ValueError("CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL is not set")
        response = await asyncio.to_thread(
            requests.post,
            CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL,
            json={"text": "\n".join(lines)},
            timeout=SLACK_TIMEOUT_SEC,
        )
        response.raise_for_status()
    except Exception as e:
        # requests errors carry the webhook URL, which is a secret
        logger.error(f"Slack alert failed for stuck repositories {urls}: {type(e).__name__}")
