import importlib
from unittest.mock import AsyncMock, Mock

import pytest

from crowdmail.enums import ListState
from crowdmail.errors import ParseProcessError, ParseTimeoutError
from crowdmail.models.list import MailingList

REQUIRED_SETTINGS = {
    "CROWD_DB_WRITE_HOST": "localhost",
    "CROWD_DB_PORT": "5432",
    "CROWD_DB_USERNAME": "user",
    "CROWD_DB_PASSWORD": "password",
    "CROWD_DB_DATABASE": "database",
    "CROWD_KAFKA_BROKERS": "localhost:9092",
    "CROWD_KAFKA_TOPIC": "topic",
}
MAILING_LIST = MailingList(
    id="33333333-3333-3333-3333-333333333333",
    name="list",
    source_url="https://lore.example.org/list",
    segment_id="11111111-1111-1111-1111-111111111111",
    integration_id="22222222-2222-2222-2222-222222222222",
)
PARSED = {
    "activityData": {"timestamp": "2024-01-01T12:00:00.000000Z", "sourceId": "msg@example.com"}
}


@pytest.fixture
def list_worker(monkeypatch):
    for name, value in REQUIRED_SETTINGS.items():
        monkeypatch.setenv(name, value)
    worker = importlib.import_module("crowdmail.worker.list_worker")
    monkeypatch.setattr(worker, "ensure_mirror", AsyncMock(return_value="/lore/list"))
    monkeypatch.setattr(worker, "discover_shards", Mock(return_value=["/lore/list/git/0.git"]))
    monkeypatch.setattr(worker, "read_email", Mock(return_value=(b"message", "blob")))
    monkeypatch.setattr(worker, "batch_insert_activities", AsyncMock())
    monkeypatch.setattr(worker.queue_service, "send_batch_activities", AsyncMock())
    monkeypatch.setattr(worker, "update_processed_heads", AsyncMock())
    monkeypatch.setattr(worker, "mark_list_processed", AsyncMock())
    return worker


@pytest.mark.asyncio
async def test_slow_message_is_skipped_and_parse_process_failure_stops_before_the_message(
    list_worker, monkeypatch
):
    outcomes = {
        "parsed": PARSED,
        "slow": ParseTimeoutError("slow"),
        "unavailable": ParseProcessError("unavailable"),
        "never-reached": PARSED,
    }
    monkeypatch.setattr(list_worker, "new_commits", AsyncMock(return_value=list(outcomes)))

    async def parse(message, source, channel, git_id, *rest, timeout_sec):
        outcome = outcomes[git_id]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(list_worker, "parse_email_with_time_limit", parse)

    await list_worker._process_single_list(MAILING_LIST)

    list_worker.update_processed_heads.assert_awaited_once_with(MAILING_LIST.id, {"0": "slow"})
    (inserted,) = list_worker.batch_insert_activities.await_args.args
    assert [record[2]["data"]["sourceId"] for record in inserted] == ["msg@example.com"]
    list_worker.mark_list_processed.assert_awaited_once_with(MAILING_LIST.id, ListState.FAILED)
