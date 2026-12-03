"""多版本遥测 Schema 兼容桥接引擎、DAG 环检测与版本化缓存。"""

from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timezone
import hashlib
import json
import math
from typing import Any, Iterable, Mapping

from .contracts import (
    BridgeCacheStats,
    BridgeOutput,
    CanonicalTelemetryFrame,
    FeatureGraphCycleError,
    SchemaMigrationRule,
    SchemaRegistrySpec,
)

DEFAULT_SENTINELS: frozenset[str] = frozenset(
    {"", "-", "--", "n/a", "na", "null", "none", "nil", "nan", "未知", "缺失", "暂无", "unknown"}
)


def compute_canonical_digest(payload: Any) -> str:
    """对任意 JSON 可序列化对象生成确定性 SHA-256 摘要。"""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def validate_feature_graph_dag(edges: Iterable[tuple[str, str]]) -> list[str]:
    """校验特征变换依赖图为严格 DAG；若存在环依赖则抛出 FeatureGraphCycleError。"""
    adjacency: dict[str, list[str]] = defaultdict(list)
    indegree: dict[str, int] = {}
    edge_list = list(edges)

    for src_node, dst_node in edge_list:
        adjacency[src_node].append(dst_node)
        indegree.setdefault(src_node, 0)
        indegree[dst_node] = indegree.get(dst_node, 0) + 1
        if src_node == dst_node:
            raise FeatureGraphCycleError([src_node, dst_node])

    ready_queue: deque[str] = deque(sorted(node for node, deg in indegree.items() if deg == 0))
    topo_order: list[str] = []

    while ready_queue:
        current = ready_queue.popleft()
        topo_order.append(current)
        for neighbor in sorted(adjacency.get(current, [])):
            indegree[neighbor] -= 1
            if indegree[neighbor] == 0:
                ready_queue.append(neighbor)

    if len(topo_order) != len(indegree):
        remaining = {node for node, deg in indegree.items() if deg > 0}
        cycle_nodes = _extract_cycle_path(adjacency, remaining)
        raise FeatureGraphCycleError(cycle_nodes)

    return topo_order


def _extract_cycle_path(adjacency: Mapping[str, list[str]], remaining: set[str]) -> list[str]:
    visited: set[str] = set()
    stack: list[str] = []
    on_stack: set[str] = set()

    def dfs(node: str) -> list[str] | None:
        visited.add(node)
        stack.append(node)
        on_stack.add(node)
        for neighbor in adjacency.get(node, []):
            if neighbor not in remaining:
                continue
            if neighbor in on_stack:
                start_idx = stack.index(neighbor)
                return stack[start_idx:] + [neighbor]
            if neighbor not in visited:
                found = dfs(neighbor)
                if found is not None:
                    return found
        stack.pop()
        on_stack.remove(node)
        return None

    for start_node in sorted(remaining):
        if start_node not in visited:
            found_cycle = dfs(start_node)
            if found_cycle is not None:
                return found_cycle
    return sorted(remaining)


class VersionedTransformCache:
    """绑定代码版本、Schema 版本、配置哈希与上游摘要的失效感知缓存。"""

    def __init__(self, max_entries: int = 2048) -> None:
        self._max_entries = max(16, int(max_entries))
        self._store: dict[str, CanonicalTelemetryFrame] = {}
        self._order: deque[str] = deque()
        self._payload_to_last_config: dict[str, str] = {}
        self.hits = 0
        self.misses = 0
        self.invalidations = 0

    def build_key(
        self,
        *,
        code_version: str,
        schema_version: str,
        config_hash: str,
        upstream_digest: str,
        payload_digest: str,
    ) -> str:
        return compute_canonical_digest(
            {
                "code_version": code_version,
                "schema_version": schema_version,
                "config_hash": config_hash,
                "upstream_digest": upstream_digest,
                "payload_digest": payload_digest,
            }
        )

    def lookup(
        self,
        cache_key: str,
        payload_digest: str,
        config_fingerprint: str,
    ) -> tuple[CanonicalTelemetryFrame | None, str]:
        cached = self._store.get(cache_key)
        if cached is not None:
            self.hits += 1
            return cached, ""
        self.misses += 1
        previous_fp = self._payload_to_last_config.get(payload_digest)
        if previous_fp is not None and previous_fp != config_fingerprint:
            self.invalidations += 1
            return None, "upstream_config_or_version_changed"
        return None, "cold_cache_miss"

    def put(
        self,
        cache_key: str,
        payload_digest: str,
        config_fingerprint: str,
        frame: CanonicalTelemetryFrame,
    ) -> None:
        if cache_key not in self._store:
            if len(self._store) >= self._max_entries and self._order:
                oldest = self._order.popleft()
                self._store.pop(oldest, None)
            self._order.append(cache_key)
        self._store[cache_key] = frame
        self._payload_to_last_config[payload_digest] = config_fingerprint

    def stats(self, active_config_hash: str) -> BridgeCacheStats:
        return BridgeCacheStats(
            hits=self.hits,
            misses=self.misses,
            invalidations=self.invalidations,
            entries=len(self._store),
            active_config_hash=active_config_hash,
        )


def _is_sentinel(raw_value: Any, sentinels: frozenset[str]) -> bool:
    if raw_value is None:
        return True
    if isinstance(raw_value, bool):
        return False
    if isinstance(raw_value, float) and math.isnan(raw_value):
        return True
    if isinstance(raw_value, str):
        return raw_value.strip().lower() in sentinels
    return False


def _coerce_optional_float(
    raw_value: Any,
    sentinels: frozenset[str],
    field_name: str,
    notes: list[str],
    missing_fields: list[str],
) -> float | None:
    if _is_sentinel(raw_value, sentinels):
        missing_fields.append(field_name)
        return None
    if isinstance(raw_value, bool):
        notes.append(f"widened_bool:{field_name}")
        return 1.0 if raw_value else 0.0
    if isinstance(raw_value, (int, float)):
        numeric = float(raw_value)
        if math.isfinite(numeric):
            return numeric
        missing_fields.append(field_name)
        notes.append(f"dropped_non_finite:{field_name}")
        return None
    if isinstance(raw_value, str):
        cleaned = raw_value.strip().lower().replace("kw", "").replace("v", "").replace("℃", "").strip()
        if cleaned in sentinels:
            missing_fields.append(field_name)
            return None
        try:
            numeric = float(cleaned)
            if math.isfinite(numeric):
                notes.append(f"coerced_str_float:{field_name}")
                return numeric
        except ValueError:
            missing_fields.append(field_name)
            notes.append(f"unparseable_float:{field_name}")
            return None
    missing_fields.append(field_name)
    notes.append(f"unsupported_type:{field_name}")
    return None


def _coerce_optional_int(
    raw_value: Any,
    sentinels: frozenset[str],
    field_name: str,
    notes: list[str],
    missing_fields: list[str],
) -> int | None:
    numeric = _coerce_optional_float(raw_value, sentinels, field_name, notes, missing_fields)
    if numeric is None:
        return None
    if not isinstance(raw_value, int) or isinstance(raw_value, bool):
        notes.append(f"coerced_to_int:{field_name}")
    return max(0, int(round(numeric)))


def _coerce_event_ts(raw_value: Any, notes: list[str]) -> int:
    if isinstance(raw_value, (int, float)) and not isinstance(raw_value, bool):
        numeric = float(raw_value)
        if abs(numeric) > 1e11:
            notes.append("converted_ms_to_sec:event_ts")
            return int(numeric // 1000)
        return int(numeric)
    if isinstance(raw_value, str):
        stripped = raw_value.strip()
        if stripped.isdigit():
            return _coerce_event_ts(int(stripped), notes)
        iso_text = stripped[:-1] + "+00:00" if stripped.endswith("Z") else stripped
        parsed_dt = datetime.fromisoformat(iso_text)
        if parsed_dt.tzinfo is None:
            parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
        notes.append("parsed_iso_ts:event_ts")
        return int(parsed_dt.timestamp())
    raise ValueError(f"Unsupported event_ts value: {raw_value!r}")


def _coerce_fault_codes(raw_value: Any, sentinels: frozenset[str], notes: list[str]) -> tuple[str, ...]:
    if raw_value is None or raw_value is False or raw_value == 0:
        return ()
    if raw_value is True or raw_value == 1:
        notes.append("widened_bool_fault_flag")
        return ("E_LEGACY_FAULT",)
    if isinstance(raw_value, str):
        stripped = raw_value.strip()
        if not stripped or stripped.lower() in sentinels or stripped.lower() in {"ok", "normal", "0", "false"}:
            return ()
        parts = [item.strip().upper() for item in stripped.replace(";", ",").split(",") if item.strip()]
        if parts:
            notes.append("split_str_fault_codes")
        return tuple(dict.fromkeys(parts))
    if isinstance(raw_value, (list, tuple, set)):
        normalized: list[str] = []
        for entry in raw_value:
            if entry is None:
                continue
            text_item = str(entry).strip().upper()
            if text_item and text_item.lower() not in sentinels and text_item not in {"OK", "NONE", "0"}:
                normalized.append(text_item)
        return tuple(dict.fromkeys(normalized))
    notes.append("stringified_fault_code")
    return (str(raw_value).strip().upper(),)


class SchemaVersionBridge:
    """充电桩多版本遥测特征兼容桥接器（支持列改名、类型放宽与配置版本失效）。"""

    def __init__(self, spec: SchemaRegistrySpec, cache: VersionedTransformCache | None = None) -> None:
        validate_feature_graph_dag(spec.feature_graph_edges)
        self._spec = spec
        self._cache = cache or VersionedTransformCache()
        self._config_hash = compute_canonical_digest(spec.to_dict())
        self._topo_order = validate_feature_graph_dag(spec.feature_graph_edges)

    @classmethod
    def from_config_dict(cls, raw_cfg: Mapping[str, Any]) -> "SchemaVersionBridge":
        raw_rules = raw_cfg.get("schema_versions", {})
        rules: dict[str, SchemaMigrationRule] = {}
        for ver_name, ver_body in raw_rules.items():
            aliases = {
                canonical_name: tuple(alias_list)
                for canonical_name, alias_list in ver_body.get("field_aliases", {}).items()
            }
            rules[str(ver_name)] = SchemaMigrationRule(
                version=str(ver_name),
                description=str(ver_body.get("description", "")),
                field_aliases=aliases,
                power_scale_factor=float(ver_body.get("power_scale_factor", 1.0)),
                default_voltage_v=float(ver_body.get("default_voltage_v", 750.0)),
            )
        sentinels = frozenset(str(item).strip().lower() for item in raw_cfg.get("null_sentinels", DEFAULT_SENTINELS))
        edges = tuple((str(pair[0]), str(pair[1])) for pair in raw_cfg.get("feature_graph_edges", []))
        spec = SchemaRegistrySpec(
            code_version=str(raw_cfg.get("code_version", "ev_feat_default")),
            active_schema_version=str(raw_cfg.get("active_schema_version", "v3")),
            null_sentinels=sentinels,
            rules=rules,
            feature_graph_edges=edges,
        )
        return cls(spec)

    @property
    def config_hash(self) -> str:
        return self._config_hash

    @property
    def active_schema_version(self) -> str:
        return self._spec.active_schema_version

    @property
    def topo_order(self) -> tuple[str, ...]:
        return tuple(self._topo_order)

    def update_spec(self, new_spec: SchemaRegistrySpec) -> str:
        """更新上游 Schema 注册配置并刷新配置哈希，使陈旧缓存自动失效。"""
        topo = validate_feature_graph_dag(new_spec.feature_graph_edges)
        self._spec = new_spec
        self._topo_order = topo
        self._config_hash = compute_canonical_digest(new_spec.to_dict())
        return self._config_hash

    def cache_stats(self) -> BridgeCacheStats:
        return self._cache.stats(self._config_hash)

    def _detect_schema_version(self, payload: Mapping[str, Any]) -> str:
        explicit = payload.get("schema_version") or payload.get("schema_ver") or payload.get("protocol_version")
        if isinstance(explicit, str) and explicit.strip() in self._spec.rules:
            return explicit.strip()
        if "pile_id" in payload or "free_guns" in payload or "wait_cars" in payload:
            return "v1"
        if "site_code" in payload or "idle_plugs" in payload or "queue_len" in payload:
            return "v2"
        return self._spec.active_schema_version

    def _pick_alias(
        self,
        payload: Mapping[str, Any],
        rule: SchemaMigrationRule,
        canonical_name: str,
        notes: list[str],
    ) -> Any:
        candidates = rule.field_aliases.get(canonical_name, (canonical_name,))
        for alias in candidates:
            if alias in payload:
                if alias != canonical_name:
                    notes.append(f"rename:{alias}->{canonical_name}")
                return payload[alias]
        if canonical_name in payload:
            return payload[canonical_name]
        return None

    def bridge(
        self,
        raw_payload: Mapping[str, Any],
        *,
        upstream_digest: str = "upstream_base",
    ) -> BridgeOutput:
        """将任意版本的充电桩遥测记录桥接为规范帧，并走版本失效感知缓存。"""
        source_version = self._detect_schema_version(raw_payload)
        rule = self._spec.rules.get(source_version)
        if rule is None:
            raise ValueError(f"Unknown telemetry schema version: {source_version}")

        payload_digest = compute_canonical_digest(dict(raw_payload))
        config_fingerprint = f"{self._spec.code_version}:{self._config_hash}:{upstream_digest}"
        cache_key = self._cache.build_key(
            code_version=self._spec.code_version,
            schema_version=source_version,
            config_hash=self._config_hash,
            upstream_digest=upstream_digest,
            payload_digest=payload_digest,
        )
        cached_frame, invalidation_reason = self._cache.lookup(cache_key, payload_digest, config_fingerprint)
        if cached_frame is not None:
            return BridgeOutput(
                frame=cached_frame,
                cache_hit=True,
                cache_key=cache_key,
                invalidation_reason="",
            )

        notes: list[str] = []
        missing_fields: list[str] = []
        sentinels = self._spec.null_sentinels

        raw_station = self._pick_alias(raw_payload, rule, "station_id", notes)
        if _is_sentinel(raw_station, sentinels):
            raise ValueError("Telemetry frame missing station_id after schema alias mapping")
        station_id = str(raw_station).strip().upper()

        raw_corridor = self._pick_alias(raw_payload, rule, "corridor_id", notes)
        corridor_id = "UNKNOWN_CORRIDOR" if _is_sentinel(raw_corridor, sentinels) else str(raw_corridor).strip().upper()

        raw_ts = self._pick_alias(raw_payload, rule, "event_ts", notes)
        event_ts = _coerce_event_ts(raw_ts, notes)

        available = _coerce_optional_int(
            self._pick_alias(raw_payload, rule, "available_connectors", notes),
            sentinels,
            "available_connectors",
            notes,
            missing_fields,
        )
        total = _coerce_optional_int(
            self._pick_alias(raw_payload, rule, "total_connectors", notes),
            sentinels,
            "total_connectors",
            notes,
            missing_fields,
        )
        queued = _coerce_optional_int(
            self._pick_alias(raw_payload, rule, "queued_vehicles", notes),
            sentinels,
            "queued_vehicles",
            notes,
            missing_fields,
        )
        rated_kw = _coerce_optional_float(
            self._pick_alias(raw_payload, rule, "rated_power_kw", notes),
            sentinels,
            "rated_power_kw",
            notes,
            missing_fields,
        )
        live_kw = _coerce_optional_float(
            self._pick_alias(raw_payload, rule, "live_power_kw", notes),
            sentinels,
            "live_power_kw",
            notes,
            missing_fields,
        )
        temp_c = _coerce_optional_float(
            self._pick_alias(raw_payload, rule, "ambient_temp_c", notes),
            sentinels,
            "ambient_temp_c",
            notes,
            missing_fields,
        )
        voltage_val = _coerce_optional_float(
            self._pick_alias(raw_payload, rule, "voltage_v", notes),
            sentinels,
            "voltage_v",
            notes,
            missing_fields,
        )
        if voltage_val is None:
            voltage_val = rule.default_voltage_v
            notes.append(f"default_voltage:{rule.default_voltage_v}")

        if rated_kw is not None:
            rated_kw = round(rated_kw * rule.power_scale_factor, 3)
        if live_kw is not None:
            live_kw = round(live_kw * rule.power_scale_factor, 3)

        fault_codes = _coerce_fault_codes(
            self._pick_alias(raw_payload, rule, "fault_codes", notes),
            sentinels,
            notes,
        )

        if total is not None and available is not None and available > total:
            notes.append(f"clamped_available:{available}->{total}")
            available = total

        frame_core = {
            "station_id": station_id,
            "corridor_id": corridor_id,
            "event_ts": event_ts,
            "source_schema_version": source_version,
            "target_schema_version": self._spec.active_schema_version,
            "available_connectors": available,
            "total_connectors": total,
            "queued_vehicles": queued,
            "rated_power_kw": rated_kw,
            "live_power_kw": live_kw,
            "ambient_temp_c": temp_c,
            "voltage_v": voltage_val,
            "fault_codes": list(fault_codes),
            "config_hash": self._config_hash,
        }
        frame_digest = compute_canonical_digest(frame_core)

        frame = CanonicalTelemetryFrame(
            station_id=station_id,
            corridor_id=corridor_id,
            event_ts=event_ts,
            source_schema_version=source_version,
            target_schema_version=self._spec.active_schema_version,
            available_connectors=available,
            total_connectors=total,
            queued_vehicles=queued,
            rated_power_kw=rated_kw,
            live_power_kw=live_kw,
            ambient_temp_c=temp_c,
            voltage_v=voltage_val,
            fault_codes=fault_codes,
            sentinel_missing_fields=tuple(dict.fromkeys(missing_fields)),
            migration_notes=tuple(dict.fromkeys(notes)),
            config_hash=self._config_hash,
            frame_digest=frame_digest,
        )
        self._cache.put(cache_key, payload_digest, config_fingerprint, frame)
        return BridgeOutput(
            frame=frame,
            cache_hit=False,
            cache_key=cache_key,
            invalidation_reason=invalidation_reason,
        )
