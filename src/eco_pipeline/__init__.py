"""eco_pipeline — generic engine for ecologist workflow pipelines.

Concrete entry points are re-exported here so clients never import the
contract stubs in ``eco_pipeline.interfaces`` (whose ``Pipeline``,
``TableSet`` … raise ``NotImplementedError`` by design).
"""

from .corrections import (
    CorrectionSet,
    CorrectionTargetMissingError,
    DropRecord,
    PatchRecord,
)
from .epicollect import (
    EpicollectCredentials,
    EpicollectExport,
    EpicollectProject,
    EpicollectPullAdapter,
    EpicollectPullSpec,
)
from .folders import GoogleDrive
from .google_auth import GoogleOAuth
from .gsheets import BundledJSON, GoogleSheetsWorkbook, GoogleSheetTab
from .interfaces import (
    BatchReport,
    CSVFile,
    FieldSpec,
    JSONFile,
    MediaResult,
    TableSpec,
    ZippedCSV,
)
from .lock import PipelineLock, PipelineLockedError
from .media import MediaArchive
from .pipeline import Pipeline
from .rawstore import EmptyLiveSourceError
from .sqlite_release import (
    AdapterStatus,
    ChecksumMismatchError,
    DatabaseNotFoundError,
    DevModeError,
    DevModeRequiredError,
    DirtyGitRepoError,
    GitHubAPIError,
    ReleaseInfo,
    ReleaseMetadata,
    RemoteConflictError,
    SQLiteAdapterError,
    SQLiteReleaseAdapter,
    StaleCodeError,
)

__all__ = [
    "AdapterStatus",
    "BatchReport",
    "BundledJSON",
    "CSVFile",
    "ChecksumMismatchError",
    "CorrectionSet",
    "CorrectionTargetMissingError",
    "DatabaseNotFoundError",
    "DevModeError",
    "DevModeRequiredError",
    "DirtyGitRepoError",
    "DropRecord",
    "EmptyLiveSourceError",
    "EpicollectCredentials",
    "EpicollectExport",
    "EpicollectProject",
    "EpicollectPullAdapter",
    "EpicollectPullSpec",
    "FieldSpec",
    "GitHubAPIError",
    "GoogleDrive",
    "GoogleOAuth",
    "GoogleSheetTab",
    "GoogleSheetsWorkbook",
    "JSONFile",
    "MediaArchive",
    "MediaResult",
    "PatchRecord",
    "Pipeline",
    "PipelineLock",
    "PipelineLockedError",
    "ReleaseInfo",
    "ReleaseMetadata",
    "RemoteConflictError",
    "SQLiteAdapterError",
    "SQLiteReleaseAdapter",
    "StaleCodeError",
    "TableSpec",
    "ZippedCSV",
]
