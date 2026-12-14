"""eco_pipeline — generic engine for ecologist workflow pipelines.

Concrete entry points are re-exported here so clients never import the
contract stubs in ``eco_pipeline.interfaces`` (whose ``Pipeline``,
``TableSet`` … raise ``NotImplementedError`` by design).
"""

from .epicollect import (
    EpicollectCredentials,
    EpicollectExport,
    EpicollectProject,
    EpicollectPullAdapter,
    EpicollectPullSpec,
)
from .folders import GoogleDrive
from .interfaces import (
    BatchReport,
    CSVFile,
    FieldSpec,
    JSONFile,
    MediaResult,
    TableSpec,
    ZippedCSV,
)
from .media import MediaArchive
from .pipeline import Pipeline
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
    "CSVFile",
    "ChecksumMismatchError",
    "DatabaseNotFoundError",
    "DevModeError",
    "DevModeRequiredError",
    "DirtyGitRepoError",
    "EpicollectCredentials",
    "EpicollectExport",
    "EpicollectProject",
    "EpicollectPullAdapter",
    "EpicollectPullSpec",
    "FieldSpec",
    "GitHubAPIError",
    "GoogleDrive",
    "JSONFile",
    "MediaArchive",
    "MediaResult",
    "Pipeline",
    "ReleaseInfo",
    "ReleaseMetadata",
    "RemoteConflictError",
    "SQLiteAdapterError",
    "SQLiteReleaseAdapter",
    "StaleCodeError",
    "TableSpec",
    "ZippedCSV",
]
