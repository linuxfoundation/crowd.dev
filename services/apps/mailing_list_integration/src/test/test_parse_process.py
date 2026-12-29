import asyncio
import time

import pytest

from crowdmail.errors import ParseError, ParseProcessError, ParseTimeoutError
from crowdmail.services.parse import noteren, parse_process
from crowdmail.services.parse.parse_process import (
    parse_email_with_time_limit,
    stop_parse_process,
)

PARSE_ARGS = (
    "https://lore.example.org/list",
    "list",
    "commit1",
    "blob1",
    "11111111-1111-1111-1111-111111111111",
    "22222222-2222-2222-2222-222222222222",
)
TIME_LIMIT_SEC = 1
NORMAL_MESSAGE = (
    b"From: Alice Example <alice@example.com>\n"
    b"Subject: [PATCH] x\n"
    b"Date: Mon, 1 Jan 2024 12:00:00 +0000\n"
    b"Message-ID: <msg@example.com>\n"
    b"References: <a@example.com> <b@example.com>\n"
    b"\n"
    b"line one\n"
)
SLOW_MESSAGE = b"From: " + b'"a' * 24_000 + b"\nMessage-ID: <slow@example.com>\n\nbody\n"


@pytest.fixture(autouse=True)
def _stopped_parse_process():
    yield
    stop_parse_process()


@pytest.mark.asyncio
async def test_parses_message_exactly_like_parse_email():
    parsed = await parse_email_with_time_limit(
        NORMAL_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC
    )

    assert parsed == noteren.parse_email(NORMAL_MESSAGE, *PARSE_ARGS)
    assert type(parsed["activityData"]["title"]) is str


@pytest.mark.asyncio
async def test_slow_message_times_out_without_blocking_loop_and_next_message_parses():
    await parse_email_with_time_limit(NORMAL_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC)
    ticks = 0

    async def tick():
        nonlocal ticks
        while True:
            await asyncio.sleep(0.05)
            ticks += 1

    ticker = asyncio.create_task(tick())
    started = time.monotonic()
    with pytest.raises(ParseTimeoutError):
        await parse_email_with_time_limit(SLOW_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC)
    elapsed = time.monotonic() - started
    ticker.cancel()

    assert elapsed < TIME_LIMIT_SEC + 1
    assert ticks >= TIME_LIMIT_SEC / 0.05 / 2
    assert await parse_email_with_time_limit(
        NORMAL_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC
    ) == noteren.parse_email(NORMAL_MESSAGE, *PARSE_ARGS)


@pytest.mark.asyncio
async def test_parse_email_failure_raises_with_original_error_text():
    with pytest.raises(ParseError, match="AttributeError.*decode"):
        await parse_email_with_time_limit("not bytes", *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC)


@pytest.mark.asyncio
async def test_failed_process_start_is_not_a_message_failure_and_next_message_parses(monkeypatch):
    def failing_start(self):
        raise OSError("cannot start")

    with monkeypatch.context() as patched:
        patched.setattr(parse_process._context.Process, "start", failing_start)
        with pytest.raises(ParseProcessError, match="cannot start"):
            await parse_email_with_time_limit(
                NORMAL_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC
            )

    assert await parse_email_with_time_limit(
        NORMAL_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC
    ) == noteren.parse_email(NORMAL_MESSAGE, *PARSE_ARGS)


@pytest.mark.asyncio
async def test_message_is_parsed_again_when_process_is_killed_during_parsing():
    await parse_email_with_time_limit(NORMAL_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC)
    killed_process = parse_process._process
    parsing = asyncio.create_task(
        parse_email_with_time_limit(SLOW_MESSAGE, *PARSE_ARGS, timeout_sec=TIME_LIMIT_SEC)
    )
    await asyncio.sleep(0.2)
    killed_process.kill()

    with pytest.raises(ParseTimeoutError):
        await parsing
    assert parse_process._process is not killed_process
