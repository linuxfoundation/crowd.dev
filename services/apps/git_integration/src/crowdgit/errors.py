from dataclasses import dataclass

from crowdgit.enums import ErrorCode


@dataclass
class CrowdGitError(Exception):
    error_message: str = "An unknown error occurred"
    error_code: ErrorCode | None = ErrorCode.UNKNOWN
    ai_cost: int | None = 0


@dataclass
class InternalError(CrowdGitError):
    error_message: str = "Internal error"
    error_code: ErrorCode = ErrorCode.INTERNAL


@dataclass
class UnkownError(CrowdGitError):
    error_message: str = "Unkown error"
    error_code: ErrorCode = ErrorCode.UNKNOWN


@dataclass
class RepoLockingError(CrowdGitError):
    error_message: str = "Cannot acquire repo lock to start processing"
    error_code: ErrorCode = ErrorCode.INTERNAL


@dataclass
class RepoLockLostError(CrowdGitError):
    error_message: str = "Repository lock was released as stale and taken by another run"
    error_code: ErrorCode = ErrorCode.INTERNAL


@dataclass
class CommandTimeoutError(CrowdGitError):
    error_message: str = "Command execution timed out"
    error_code: ErrorCode = ErrorCode.SHELL_COMMAND_TIMEOUT


@dataclass
class DiskSpaceError(CrowdGitError):
    error_message: str = "Insufficient disk space"
    error_code: ErrorCode = ErrorCode.DISK_SPACE


@dataclass
class NetworkError(CrowdGitError):
    error_message: str = "Network connection error"
    error_code: ErrorCode = ErrorCode.NETWORK_ERROR


@dataclass
class RepoPermissionError(CrowdGitError):
    error_message: str = "Permission denied"
    error_code: ErrorCode = ErrorCode.PERMISSION_ERROR


@dataclass
class CommandExecutionError(CrowdGitError):
    error_message: str = "Command execution failed"
    error_code: ErrorCode = ErrorCode.SHELL_COMMAND_FAILED
    returncode: int | None = None


@dataclass
class CloneError(CrowdGitError):
    error_message: str = "Failed to clone repository"
    error_code: ErrorCode = ErrorCode.INTERNAL


@dataclass
class QueueConnectionError(CrowdGitError):
    error_message: str = "Failed to connect to queue"
    error_code: ErrorCode = ErrorCode.QUEUE_CONNECTION_ERROR


@dataclass
class QueueMessageProduceError(CrowdGitError):
    error_message: str = "Failed to emit message to queue"
    error_code: ErrorCode = ErrorCode.QUEUE_EMIT_ERROR


@dataclass
class ValidationError(CrowdGitError):
    error_message: str = "Failed to parse/validate repo field(s)"
    error_code: ErrorCode = ErrorCode.VALIDATION


@dataclass
class MaintainerFileNotFoundError(CrowdGitError):
    error_message: str = "No maintainer file found"
    error_code: ErrorCode = ErrorCode.NO_MAINTAINER_FILE
    ai_cost: int = 0


@dataclass
class MaintanerAnalysisError(CrowdGitError):
    error_message: str = "Failed to analyze maintainer file content"
    error_code: ErrorCode = ErrorCode.MAINTAINER_ANALYSIS_FAILED
    ai_cost: int = 0


@dataclass
class MaintainerIntervalNotElapsedError(CrowdGitError):
    error_message: str = "Maintainer processing interval has not elapsed yet"
    error_code: ErrorCode = ErrorCode.MAINTAINER_INTERVAL_NOT_ELAPSED
    ai_cost: int = 0


@dataclass
class MaintainerSkippedProjectLevelError(CrowdGitError):
    error_message: str = "Maintainer detection skipped: project-level source (.project/maintainers.yaml) is authoritative"
    error_code: ErrorCode = ErrorCode.MAINTAINER_SKIPPED_PROJECT_LEVEL_SOURCE
    ai_cost: int = 0


@dataclass
class AffiliationFileNotFoundError(CrowdGitError):
    error_message: str = "No affiliation file found in this repository"
    error_code: ErrorCode = ErrorCode.NO_AFFILIATION_FILE
    ai_cost: float = 0.0


@dataclass
class AffiliationAnalysisError(CrowdGitError):
    error_message: str = "Could not parse the affiliation file"
    error_code: ErrorCode = ErrorCode.AFFILIATION_ANALYSIS_FAILED
    retain_file_hash: bool = False


@dataclass
class AffiliationIntervalNotElapsedError(CrowdGitError):
    error_message: str = "Too soon since the last affiliation run"
    error_code: ErrorCode = ErrorCode.AFFILIATION_INTERVAL_NOT_ELAPSED
    ai_cost: float = 0.0


@dataclass
class ParentRepoInvalidError(CrowdGitError):
    error_message: str = "Parent repository is not valid or not found"
    error_code: ErrorCode = ErrorCode.PARENT_REPO_INVALID


@dataclass
class ReOnboardingRequiredError(CrowdGitError):
    error_message = "Repository cannot be processed and requires re-onboarding"
    error_code: ErrorCode = ErrorCode.REONBOARDING_REQUIRED


@dataclass
class RepoAuthRequiredError(CrowdGitError):
    error_message: str = "Repository requires authentication (likely private or deleted)"
    error_code: ErrorCode = ErrorCode.REPO_AUTH_REQUIRED


@dataclass
class RateLimitError(CrowdGitError):
    error_message: str = "Rate limited by remote server"
    error_code: ErrorCode = ErrorCode.RATE_LIMITED


@dataclass
class ForbiddenError(CrowdGitError):
    error_message: str = "Access to repository is forbidden"
    error_code: ErrorCode = ErrorCode.ACCESS_FORBIDDEN


@dataclass
class RemoteServerError(CrowdGitError):
    error_message: str = "Remote server returned an internal error"
    error_code: ErrorCode = ErrorCode.SERVER_ERROR


@dataclass
class EmptyRepoError(CrowdGitError):
    error_message: str = "Repository is empty (no branches or commits)"
    error_code: ErrorCode = ErrorCode.EMPTY_REPO
