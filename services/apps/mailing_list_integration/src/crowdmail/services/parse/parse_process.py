import asyncio
import multiprocessing
from collections.abc import Callable
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess

from crowdmail.errors import ParseError, ParseProcessError, ParseTimeoutError
from crowdmail.services.parse.noteren import parse_email

_READY = "ready"
_START_TIMEOUT_SECONDS = 60
_context = multiprocessing.get_context("spawn")
_lock = asyncio.Lock()
_process: BaseProcess | None = None
_connection: Connection | None = None


def _serve(connection: Connection) -> None:
    connection.send(_READY)
    while True:
        try:
            args = connection.recv()
        except EOFError:
            return
        try:
            response = (parse_email(*args), None)
        except Exception as e:
            response = (None, repr(e))
        connection.send(response)


async def _within_time_limit[T](transfer: Callable[[], T], timeout_sec: float) -> T:
    running = asyncio.get_running_loop().run_in_executor(None, transfer)
    try:
        return await asyncio.wait_for(asyncio.shield(running), timeout_sec)
    except BaseException:
        if not running.done():
            _process.kill()
            await asyncio.wait([running])
        if not running.cancelled():
            running.exception()
        raise


async def _start_process() -> Connection:
    global _process, _connection
    stop_parse_process()
    parent_end, child_end = _context.Pipe()
    process = _context.Process(target=_serve, args=(child_end,), daemon=True)
    try:
        process.start()
    except BaseException:
        parent_end.close()
        raise
    finally:
        child_end.close()
    _process, _connection = process, parent_end
    await _within_time_limit(parent_end.recv, _START_TIMEOUT_SECONDS)
    return parent_end


async def _running_connection() -> Connection:
    if _process is not None and _process.is_alive():
        return _connection
    try:
        return await _start_process()
    except (TimeoutError, EOFError, OSError) as e:
        exitcode = stop_parse_process()
        raise ParseProcessError(
            f"Parse process did not start (exit code {exitcode}): {e!r}"
        ) from e
    except BaseException:
        stop_parse_process()
        raise


def stop_parse_process() -> int | None:
    global _process, _connection
    if _process is None:
        return None
    process, connection = _process, _connection
    _process = _connection = None
    process.kill()
    process.join()
    connection.close()
    return process.exitcode


async def _parse_in_process(args: tuple, timeout_sec: float) -> tuple[dict | None, str | None]:
    connection = await _running_connection()

    def exchange() -> tuple[dict | None, str | None]:
        connection.send(args)
        return connection.recv()

    try:
        return await _within_time_limit(exchange, timeout_sec)
    except TimeoutError as e:
        stop_parse_process()
        raise ParseTimeoutError(f"Parsing took longer than {timeout_sec}s") from e
    except BaseException:
        stop_parse_process()
        raise


async def parse_email_with_time_limit(
    message: bytes,
    source: str,
    channel: str,
    git_id: str,
    blob_id: str,
    segment_id: str,
    integration_id: str,
    *,
    timeout_sec: float,
) -> dict:
    args = (message, source, channel, git_id, blob_id, segment_id, integration_id)
    async with _lock:
        try:
            parsed, error = await _parse_in_process(args, timeout_sec)
        except (EOFError, OSError):
            try:
                parsed, error = await _parse_in_process(args, timeout_sec)
            except (EOFError, OSError) as e:
                raise ParseError("Parse process exited twice while parsing the message") from e
    if error is not None:
        raise ParseError(error)
    return parsed
