"""M3: 多版本充电桩遥测 Schema 演进兼容桥接与配置版本缓存失效门面。"""

from .contracts import (
    BridgeCacheStats,
    BridgeOutput,
    CanonicalTelemetryFrame,
    FeatureGraphCycleError,
    SchemaMigrationRule,
    SchemaRegistrySpec,
)
from .service import (
    SchemaVersionBridge,
    VersionedTransformCache,
    compute_canonical_digest,
    validate_feature_graph_dag,
)

__all__ = [
    "BridgeCacheStats",
    "BridgeOutput",
    "CanonicalTelemetryFrame",
    "FeatureGraphCycleError",
    "SchemaMigrationRule",
    "SchemaRegistrySpec",
    "SchemaVersionBridge",
    "VersionedTransformCache",
    "compute_canonical_digest",
    "validate_feature_graph_dag",
]
