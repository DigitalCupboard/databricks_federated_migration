"""Copy federated SQL Server tables into Delta. SQL Server serves the reads and
the SHA-256 of every payload; every check and every repair runs on Databricks.
See README.md."""

from . import merkle
from .flow import Aimd, SourceUnavailable
from .migrator import (DriftError, FederatedTableMigrator, IntegrityError, Result, StillChanging, add_digests,
                       classify, pushdown_verdict)
from .merkle import proof_root, verify_proof
from .plan import Batch
from .sql import ConfigError

__all__ = ["FederatedTableMigrator", "Result", "Batch", "Aimd", "ConfigError", "IntegrityError", "DriftError",
           "StillChanging", "SourceUnavailable", "classify", "add_digests", "pushdown_verdict", "merkle", "verify_proof",
           "proof_root"]
__version__ = "0.5.1"
