import asyncio
import multiprocessing
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess

from crowdmail.errors import ParseError, ParseTimeoutError
from crowdmail.services.parse.noteren import parse_email

_READY = "ready"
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


async def _receive(connection: Connection, timeout_sec: float):
    loop = asyncio.get_running_loop()
    readable = loop.create_future()

    def mark_readable() -> None:
        if not readable.done():
            readable.set_result(None)

    loop.add_reader(connection.fileno(), mark_readable)
    try:
        await asyncio.wait_for(readable, timeout_sec)
    finally:
        loop.remove_reader(connection.fileno())
    return connection.recv()


async def _running_connection(timeout_sec: float) -> Connection:
    global _process, _connection
    if _process is not None and _process.is_alive():
        return _connection
    stop_parse_process()
    parent_end, child_end = _context.Pipe()
    _process = _context.Process(target=_serve, args=(child_end,), daemon=True)
    _process.start()
    child_end.close()
    _connection = parent_end
    await _receive(parent_end, timeout_sec)
    return parent_end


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
    async with _lock:
        try:
            connection = await _running_connection(timeout_sec)
            connection.send(
                (message, source, channel, git_id, blob_id, segment_id, integration_id)
            )
            parsed, error = await _receive(connection, timeout_sec)
        except TimeoutError as e:
            stop_parse_process()
            raise ParseTimeoutError(f"Parsing took longer than {timeout_sec}s") from e
        except (EOFError, OSError) as e:
            exitcode = stop_parse_process()
            raise ParseError(f"Parse process exited with code {exitcode}") from e
        except BaseException:
            stop_parse_process()
            raise
    if error is not None:
        raise ParseError(error)
    return parsed
