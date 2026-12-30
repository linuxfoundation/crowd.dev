import os
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from crowdgit.database import crud
from crowdgit.database.connection import close_pool, get_pool
from crowdgit.errors import RepoLockLostError
from crowdgit.services import slack

pytestmark = [
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(
        os.environ.get("GIT_INTEGRATION_DB_TESTS") != "1",
        reason="needs a disposable Postgres: set GIT_INTEGRATION_DB_TESTS=1 and CROWD_DB_*",
    ),
]

SCHEMA = """
CREATE SCHEMA IF NOT EXISTS git;
CREATE TABLE public.repositories (
    id uuid PRIMARY KEY,
    url text NOT NULL,
    "deletedAt" timestamptz
);
CREATE TABLE git."repositoryProcessing" (
    "repositoryId" uuid PRIMARY KEY REFERENCES public.repositories (id),
    state text NOT NULL,
    priority integer NOT NULL DEFAULT 2,
    "lockedAt" timestamptz,
    "lastProcessedAt" timestamptz,
    "lastProcessedCommit" text,
    branch text,
    "staleLockReleases" integer NOT NULL DEFAULT 0,
    "stuckAlertedAt" timestamptz,
    "updatedAt" timestamptz NOT NULL DEFAULT NOW()
);
"""

DROP_CREATED_TABLES = """
DROP TABLE git."repositoryProcessing";
DROP TABLE public.repositories;
"""

LONG_AGO = datetime.now(timezone.utc) - timedelta(days=3)
RECENTLY = datetime.now(timezone.utc) - timedelta(minutes=5)


@pytest_asyncio.fixture(loop_scope="module", autouse=True)
async def tables():
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
    yield
    async with pool.acquire() as conn:
        await conn.execute(DROP_CREATED_TABLES)
    await close_pool()


async def add_repo(
    url,
    state,
    locked_at=None,
    last_processed_at=None,
    commit=None,
    releases=0,
    deleted=False,
    alerted=False,
):
    repo_id = uuid.uuid4()
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            'INSERT INTO public.repositories (id, url, "deletedAt") VALUES ($1, $2, $3)',
            repo_id,
            url,
            LONG_AGO if deleted else None,
        )
        await conn.execute(
            """INSERT INTO git."repositoryProcessing" ("repositoryId", state, "lockedAt",
                "lastProcessedAt", "lastProcessedCommit", "staleLockReleases", "stuckAlertedAt",
                "updatedAt")
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)""",
            repo_id,
            state,
            locked_at,
            last_processed_at,
            commit,
            releases,
            LONG_AGO if alerted else None,
            LONG_AGO,
        )
    return repo_id


async def row(repo_id):
    pool = await get_pool()
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            'SELECT * FROM git."repositoryProcessing" WHERE "repositoryId" = $1', repo_id
        )


async def test_release_sends_each_abandoned_run_back_to_the_queue_it_came_from():
    cases = {
        "onboarding": ({"state": "processing", "locked_at": LONG_AGO}, "pending", 1),
        "retry-before-first-commit": (
            {"state": "processing", "locked_at": LONG_AGO, "last_processed_at": LONG_AGO},
            "failed",
            1,
        ),
        "recurrent": (
            {
                "state": "processing",
                "locked_at": LONG_AGO,
                "last_processed_at": LONG_AGO,
                "commit": "abc",
            },
            "failed",
            1,
        ),
        "unlocked": ({"state": "processing"}, "pending", 1),
        "capped": ({"state": "processing", "locked_at": LONG_AGO, "releases": 5}, "stuck", 0),
        "capped-deleted": (
            {"state": "processing", "locked_at": LONG_AGO, "releases": 5, "deleted": True},
            "pending",
            0,
        ),
        "finalized-capped": (
            {"state": "auth_required", "locked_at": LONG_AGO, "releases": 5},
            "auth_required",
            5,
        ),
        "live": ({"state": "processing", "locked_at": RECENTLY}, "processing", 0),
    }
    ids = {
        name: await add_repo(f"https://example.com/{name}", **row_)
        for name, (row_, _, _) in cases.items()
    }

    released = await crud.release_stale_repos()

    assert {r["url"] for r in released} == {
        f"https://example.com/{name}" for name in cases if name != "live"
    }
    for name, (_, state, releases) in cases.items():
        saved = await row(ids[name])
        assert (name, saved["state"], saved["staleLockReleases"]) == (name, state, releases)
        assert (saved["lockedAt"] is None) == (name != "live")


async def test_a_run_whose_lock_was_taken_over_cannot_write_or_unlock():
    repo_id = await add_repo("https://example.com/taken", "processing", locked_at=RECENTLY)
    old_lock = RECENTLY - timedelta(days=2)

    with pytest.raises(RepoLockLostError):
        await crud.update_last_processed_commit(str(repo_id), old_lock, "old", "main")
    assert not await crud.mark_repo_as_processed(str(repo_id), old_lock, "completed")
    await crud.release_repo(str(repo_id), old_lock)

    saved = await row(repo_id)
    assert (saved["state"], saved["lastProcessedCommit"], saved["lockedAt"]) == (
        "processing",
        None,
        RECENTLY,
    )

    await crud.update_last_processed_commit(str(repo_id), RECENTLY, "new", "main")
    assert await crud.mark_repo_as_processed(str(repo_id), RECENTLY, "completed")
    await crud.release_repo(str(repo_id), RECENTLY)
    saved = await row(repo_id)
    assert (saved["state"], saved["lastProcessedCommit"], saved["lockedAt"]) == (
        "completed",
        "new",
        None,
    )


async def test_a_stuck_alert_is_retried_until_slack_accepts_it(monkeypatch):
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute("""UPDATE git."repositoryProcessing" SET "stuckAlertedAt" = NOW()""")
    stuck = [await add_repo(f"https://example.com/stuck-{i}", "stuck") for i in range(3)]
    await add_repo("https://example.com/told", "stuck", alerted=True)
    await add_repo("https://example.com/gone", "stuck", deleted=True)
    post = AsyncMock(side_effect=[ConnectionError("down"), None, None])
    monkeypatch.setattr(slack, "_post", post)
    monkeypatch.setattr(slack, "CDP_INTEGRATIONS_ALERTS_SLACK_WEBHOOK_URL", "https://hooks")
    monkeypatch.setattr(slack, "ALERT_BATCH_SIZE", 2)

    monkeypatch.setattr(slack, "_next_attempt_at", 0.0)
    await slack.alert_stuck_repositories()
    assert all([(await row(repo_id))["stuckAlertedAt"] is None for repo_id in stuck])

    monkeypatch.setattr(slack, "_next_attempt_at", 0.0)
    await slack.alert_stuck_repositories()

    posted = " ".join(call.args[0] for call in post.await_args_list[1:])
    assert [f"https://example.com/stuck-{i}" in posted for i in range(3)] == [True] * 3
    assert "told" not in posted and "gone" not in posted
    assert all([(await row(repo_id))["stuckAlertedAt"] is not None for repo_id in stuck])
