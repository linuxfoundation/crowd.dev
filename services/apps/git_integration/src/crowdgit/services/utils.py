import asyncio
import codecs
import contextlib
import os
import re
import signal
from collections.abc import Iterator
from urllib.parse import urlparse

from crowdgit.errors import (
    CommandExecutionError,
    CommandTimeoutError,
    DiskSpaceError,
    EmptyRepoError,
    ForbiddenError,
    NetworkError,
    RateLimitError,
    RemoteServerError,
    RepoAuthRequiredError,
    RepoPermissionError,
    ValidationError,
)
from crowdgit.logger import logger
from crowdgit.settings import GIT_LS_REMOTE_TIMEOUT_SEC


def safe_decode(data: bytes) -> str:
    """
    Safely decode bytes to string, handling various encodings that might be present in git output.

    Git repositories can contain commit messages and other text in various encodings.
    This function attempts to decode using UTF-8 first, then tries more specific encodings
    (CP1252, ISO-8859-1) before falling back to UTF-8 with error replacement, which
    replaces invalid bytes with the Unicode replacement character (�).

    Args:
        data: Raw bytes to decode

    Returns:
        str: Decoded string using the most appropriate encoding, with invalid bytes replaced if necessary
    """
    if not data:
        return ""

    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        logger.warning("Failed to decode output to utf-8")
        pass

    # CP1252 is common for Windows-generated content and has specific byte mappings
    # ISO-8859-1 is a common legacy encoding for Western European languages
    for encoding in ("iso-8859-1", "cp1252"):
        logger.info(f"Trying {encoding} decoding")
        try:
            return data.decode(encoding)
        except Exception:
            continue
    logger.warning("Fallback to utf-8 decoding with replacement")
    # Final fallback: UTF-8 with error replacement (replaces invalid bytes with �)
    return data.decode("utf-8", errors="replace")


def parse_repo_url(repo_url: str):
    """
    Parse repository url and returns owner and repo_name
    """
    parsed_url = urlparse(repo_url)
    path_parts = parsed_url.path.strip("/").split("/")

    if len(path_parts) >= 2:
        return path_parts[:2]
    raise ValidationError("Failed to get owner and repo_name from repo_url")


ALLOWED_REMOTE_SCHEMES = ("https", "http", "git")
GIT_ENV_OVERRIDES = {
    "GIT_ALLOW_PROTOCOL": ":".join(ALLOWED_REMOTE_SCHEMES),
    "GIT_TERMINAL_PROMPT": "0",
    "GIT_HTTP_LOW_SPEED_LIMIT": os.environ.get("GIT_HTTP_LOW_SPEED_LIMIT", "1000"),
    "GIT_HTTP_LOW_SPEED_TIME": os.environ.get("GIT_HTTP_LOW_SPEED_TIME", "600"),
}


def validate_remote_url(remote_url: str) -> None:
    try:
        parsed = urlparse(remote_url)
        hostname = parsed.hostname
    except ValueError:
        parsed, hostname = None, None
    if (
        parsed is None
        or any(char == "\\" or char.isspace() for char in remote_url)
        or parsed.scheme not in ALLOWED_REMOTE_SCHEMES
        or not hostname
    ):
        raise ValidationError(error_message=f"Unsupported repository remote: {remote_url}")


def get_repo_name(remote: str) -> str:
    """
    Get the domain and path segments from the remote URL and join them with '-'.

    Args:
        remote: The remote URL of the repository.

    Returns:
        The domain and path segments joined by '-', without the '.git' extension.

    Examples:
        >>> get_repo_name("https://github.com/user/repo.git")
        'github.com-user-repo'

        >>> get_repo_name("https://gerrit.fd.io/r/hc2vpp")
        'gerrit.fd.io-r-hc2vpp'
    """
    # Remove the protocol (http or https)
    remote = re.sub(r"^https?://", "", remote)
    # Remove the '.git' extension if present
    if remote.endswith(".git"):
        remote = remote[:-4]
    # Split by '/' and join with '-'
    parts = remote.strip().rstrip("/").split("/")
    return "-".join(parts)


async def get_remote_default_branch(remote_url: str) -> str | None:
    """Get the default branch of a remote repository without cloning

    Args:
        remote_url: The URL of the remote repository.

    Returns:
        The default branch name, or None if unable to determine.
    """
    try:
        # Use git ls-remote to get the symbolic reference for HEAD
        output = await run_shell_command(
            ["git", "ls-remote", "--symref", "--", remote_url, "HEAD"],
            timeout=GIT_LS_REMOTE_TIMEOUT_SEC,
        )

        # Parse the output to find the symbolic reference
        # Output format: "ref: refs/heads/main\tHEAD\n<commit_hash>\tHEAD"
        lines = output.strip().split("\n")
        for line in lines:
            if line.startswith("ref: refs/heads/"):
                # Extract branch name from "ref: refs/heads/main"
                return line.split("refs/heads/")[-1].split("\t")[0]

        # Fallback: if symbolic ref not available, try common branches
        for branch in ["main", "master"]:
            try:
                output = await run_shell_command(
                    ["git", "ls-remote", "--heads", "--", remote_url, branch],
                    timeout=GIT_LS_REMOTE_TIMEOUT_SEC,
                )
                if output.strip():
                    return branch
            except CommandExecutionError:
                continue

        return None

    except CommandExecutionError as e:
        logger.warning(f"Failed to get remote default branch for {remote_url}: {e}")
        return None


async def get_default_branch(repo_path: str) -> str:
    """Get the default branch of the repository using local repo

    Args:
        repo_path: The local path to the repository.

    Returns:
        The default branch name.
    """

    try:
        output = await run_shell_command(
            ["git", "-C", repo_path, "symbolic-ref", "refs/remotes/origin/HEAD"]
        )

        # Remove the 'refs/remotes/origin/' prefix to get the full branch name
        prefix = "refs/remotes/origin/"
        if output.startswith(prefix):
            return output[len(prefix) :]
    except CommandExecutionError:
        pass

    # Fallback: check which common branches exist locally as remote tracking branches
    for branch in ["master", "main"]:
        try:
            await run_shell_command(
                ["git", "-C", repo_path, "show-ref", "--verify", f"refs/remotes/origin/{branch}"]
            )
            return branch
        except CommandExecutionError:
            continue

    # Final fallback: detached mode
    logger.warning(f"No remote tracking branches found for {repo_path}, assuming detached mode")
    return "*"


ERROR_CLASSIFICATIONS = [
    # (stderr_patterns, exception_class)
    ({"No space left on device"}, DiskSpaceError),
    ({"Network is unreachable", "Connection refused", "Connection timed out"}, NetworkError),
    ({"Permission denied"}, RepoPermissionError),
    ({"The requested URL returned error: 403"}, ForbiddenError),
    ({"The requested URL returned error: 429"}, RateLimitError),
    ({"The requested URL returned error: 5"}, RemoteServerError),
    (
        {
            "Authentication failed",
            "could not read Username",
            "The requested URL returned error: 401",
            "Repository not found",
        },
        RepoAuthRequiredError,
    ),
    (
        {"ambiguous argument 'HEAD': unknown revision or path not in the working tree"},
        EmptyRepoError,
    ),
]


def handle_shell_errors(returncode: int, stderr_text: str, command_str: str) -> None:
    """Classify shell command stderr into specific error types and raise the appropriate exception."""
    for patterns, error_class in ERROR_CLASSIFICATIONS:
        if any(pattern in stderr_text for pattern in patterns):
            logger.error(f"{error_class.__name__}: {stderr_text}")
            raise error_class(f"{error_class.__name__} while running: {command_str}")

    logger.error(f"Command failed (exit {returncode}): {stderr_text}")
    raise CommandExecutionError(
        f"Command failed (exit {returncode}): {command_str} - {stderr_text}",
        returncode=returncode,
    )


async def run_shell_command(
    cmd: list[str],
    cwd: str = None,
    timeout: float | None = None,
    input_text: str | bytes | None = None,
    stderr_logger=None,
    stderr_log_level: str = "INFO",
) -> str:
    """
    Run shell command asynchronously and return output on success, raise exception on failure.

    Args:
        cmd: Command and arguments
        cwd: Working directory
        timeout: Command timeout in seconds
        input_text: Text (str) or bytes to send to stdin (will automatically append newline if not present)
        stderr_logger: If provided, a logger whose .info() method is called with each stderr line in real-time
        stderr_log_level: Log level for stderr lines (default: "INFO")

    Returns:
        str: Command stdout output

    Raises:
        CommandTimeoutError: When command times out
        DiskSpaceError: When disk space is insufficient
        NetworkError: When network connectivity issues occur
        RepoPermissionError: When permission is denied
        CommandExecutionError: For other command failures
    """
    process = None
    command_str = " ".join(cmd)
    env = {**os.environ, **GIT_ENV_OVERRIDES} if cmd and cmd[0] == "git" else None
    try:
        # Create subprocess with stdin pipe if input is provided
        if input_text is not None:
            process = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=cwd,
                env=env,
                start_new_session=True,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.PIPE,
            )
        else:
            process = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=cwd,
                env=env,
                start_new_session=True,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )

        # Prepare input if provided
        stdin_input = None
        if input_text is not None:
            # Handle both string and bytes input
            if isinstance(input_text, bytes):
                # If input is already bytes, ensure it ends with newline
                if not input_text.endswith(b"\n"):
                    input_text += b"\n"
                stdin_input = input_text
            else:
                # If input is string, ensure it ends with newline then encode
                if not input_text.endswith("\n"):
                    input_text += "\n"
                stdin_input = input_text.encode("utf-8")

        if stderr_logger:
            stderr_lines: list[str] = []

            async def _run_with_stderr_logging() -> bytes:
                async def _stream() -> None:
                    async for raw_line in process.stderr:
                        line = safe_decode(raw_line).rstrip()
                        if line:
                            stderr_logger.log(stderr_log_level, line)
                            stderr_lines.append(line)

                stdout, _ = await asyncio.gather(process.stdout.read(), _stream())
                await process.wait()
                return stdout

            coro = _run_with_stderr_logging()
            stdout = await (asyncio.wait_for(coro, timeout=timeout) if timeout else coro)
            stdout_text = safe_decode(stdout).strip() if stdout else ""
            stderr_text = "\n".join(stderr_lines)
        else:
            # Wait for completion with optional timeout
            if timeout:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(input=stdin_input), timeout=timeout
                )
            else:
                stdout, stderr = await process.communicate(input=stdin_input)

            # Handle potentially non-UTF-8 encoded output from git commands
            stdout_text = safe_decode(stdout).strip() if stdout else ""
            stderr_text = safe_decode(stderr).strip() if stderr else ""

        # Check return code
        if process.returncode == 0:
            return stdout_text

        handle_shell_errors(process.returncode, stderr_text, command_str)

    except asyncio.TimeoutError:
        logger.error(f"Command timed out after {timeout}s: {command_str}")
        # git's transport helpers inherit our pipes, and wait() blocks until every holder exits,
        # so the whole process group has to go, not just git.
        if process:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()
        raise CommandTimeoutError(f"Command timed out after {timeout}s: {command_str}") from None


STDOUT_READ_SIZE = 1 << 20


def _split_records(buffer: bytearray, separator: bytes, search_from: int) -> list[bytes]:
    records = []
    record_start = 0
    while (separator_index := buffer.find(separator, search_from)) != -1:
        records.append(bytes(buffer[record_start:separator_index]))
        record_start = separator_index + len(separator)
        search_from = record_start
    del buffer[:record_start]
    return records


async def read_command_records(
    cmd: list[str], separator: bytes, read_size: int = STDOUT_READ_SIZE
) -> tuple[list[bytes], str]:
    """
    Return stdout split on separator as raw records, and the encoding safe_decode would pick
    for the whole output. Errors are classified like run_shell_command.
    """
    command_str = " ".join(cmd)
    env = {**os.environ, **GIT_ENV_OVERRIDES} if cmd and cmd[0] == "git" else None
    process = await asyncio.create_subprocess_exec(
        *cmd,
        env=env,
        start_new_session=True,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stderr_task = asyncio.create_task(process.stderr.read())
    utf8_decoder = codecs.getincrementaldecoder("utf-8")()
    is_utf8 = True
    records: list[bytes] = []
    buffer = bytearray()
    try:
        while block := await process.stdout.read(read_size):
            if is_utf8:
                try:
                    utf8_decoder.decode(block)
                except UnicodeDecodeError:
                    is_utf8 = False
            search_from = max(len(buffer) - len(separator) + 1, 0)
            buffer += block
            records.extend(_split_records(buffer, separator, search_from))
        records.append(bytes(buffer))
        returncode = await process.wait()
        stderr = await stderr_task
    finally:
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()
        if not stderr_task.done():
            stderr_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stderr_task

    if returncode != 0:
        handle_shell_errors(returncode, safe_decode(stderr).strip() if stderr else "", command_str)

    if is_utf8:
        try:
            utf8_decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            is_utf8 = False
    if is_utf8:
        return records, "utf-8"
    logger.warning("Failed to decode output to utf-8")
    logger.info("Trying iso-8859-1 decoding")
    return records, "iso-8859-1"


def decode_records(records: list[bytes], encoding: str) -> Iterator[str]:
    """Yield each record decoded, releasing it from records once yielded."""
    for index, record in enumerate(records):
        records[index] = b""
        yield record.decode(encoding)
