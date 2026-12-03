"""多版本遥测 Schema 迁移契约、缓存统计与规范遥测帧定义。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class FeatureGraphCycleError(ValueError):
    """特征计算图存在环依赖时抛出的阻断异常。"""

    def __init__(self, cycle_path: list[str]) -> None:
        self.cycle_path = list(cycle_path)
        joined = " -> ".join(cycle_path)
        super().__init__(f"Feature graph cycle detected: {joined}")


@dataclass(frozen=True)
class SchemaMigrationRule:
    """单一 Schema 版本向规范模型的映射规则。"""

    version: str
    description: str
    field_aliases: dict[str, tuple[str, ...]]
    power_scale_factor: float = 1.0
    default_voltage_v: float = 750.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "description": self.description,
            "field_aliases": {key: list(vals) for key, vals in sorted(self.field_aliases.items())},
            "power_scale_factor": self.power_scale_factor,
            "default_voltage_v": self.default_voltage_v,
        }


@dataclass(frozen=True)
class SchemaRegistrySpec:
    """特征 Schema 注册表配置快照。"""

    code_version: str
    active_schema_version: str
    null_sentinels: frozenset[str]
    rules: dict[str, SchemaMigrationRule]
    feature_graph_edges: tuple[tuple[str, str], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code_version": self.code_version,
            "active_schema_version": self.active_schema_version,
            "null_sentinels": sorted(self.null_sentinels),
            "rules": {ver: rule.to_dict() for ver, rule in sorted(self.rules.items())},
            "feature_graph_edges": [list(edge) for edge in self.feature_graph_edges],
        }


@dataclass(frozen=True)
class CanonicalTelemetryFrame:
    """经过版本桥接与类型放宽后的规范化充电桩遥测帧。"""

    station_id: str
    corridor_id: str
    event_ts: int
    source_schema_version: str
    target_schema_version: str
    available_connectors: int | None
    total_connectors: int | None
    queued_vehicles: int | None
    rated_power_kw: float | None
    live_power_kw: float | None
    ambient_temp_c: float | None
    voltage_v: float
    fault_codes: tuple[str, ...]
    sentinel_missing_fields: tuple[str, ...]
    migration_notes: tuple[str, ...]
    config_hash: str
    frame_digest: str

    def has_core_live_metrics(self) -> bool:
        return (
            self.available_connectors is not None
            and self.total_connectors is not None
            and self.queued_vehicles is not None
            and self.live_power_kw is not None
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "corridor_id": self.corridor_id,
            "event_ts": self.event_ts,
            "source_schema_version": self.source_schema_version,
            "target_schema_version": self.target_schema_version,
            "available_connectors": self.available_connectors,
            "total_connectors": self.total_connectors,
            "queued_vehicles": self.queued_vehicles,
            "rated_power_kw": self.rated_power_kw,
            "live_power_kw": self.live_power_kw,
            "ambient_temp_c": self.ambient_temp_c,
            "voltage_v": self.voltage_v,
            "fault_codes": list(self.fault_codes),
            "sentinel_missing_fields": list(self.sentinel_missing_fields),
            "migration_notes": list(self.migration_notes),
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
        }


@dataclass(frozen=True)
class BridgeOutput:
    """单条遥测帧桥接结果与缓存命中状态。"""

    frame: CanonicalTelemetryFrame
    cache_hit: bool
    cache_key: str
    invalidation_reason: str = ""


@dataclass(frozen=True)
class BridgeCacheStats:
    """特征桥接缓存命中与失效观测指标。"""

    hits: int
    misses: int
    invalidations: int
    entries: int
    active_config_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "hits": self.hits,
            "misses": self.misses,
            "invalidations": self.invalidations,
            "entries": self.entries,
            "active_config_hash": self.active_config_hash,
        }
