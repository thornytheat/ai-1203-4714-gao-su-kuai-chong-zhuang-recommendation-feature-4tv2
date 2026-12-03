"""高速补能请求解析器：三态哨兵识别、数值范围校验与脏请求隔离。"""

from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any, Iterable, Mapping

from .contracts import (
    DEFAULT_NULL_SENTINELS,
    FieldState,
    QuarantinedTripRecord,
    TriStateField,
    TripBatchSummary,
    TripContext,
    TripParseResult,
)

VALID_DIRECTIONS: frozenset[str] = frozenset({"UPBOUND", "DOWNBOUND", "BOTH"})


def is_null_sentinel(raw_value: Any, sentinels: frozenset[str] = DEFAULT_NULL_SENTINELS) -> bool:
    """判断输入是否为显式空值哨兵，严格区分真实数值 0 与哨兵缺失。"""
    if raw_value is None:
        return True
    if isinstance(raw_value, bool):
        return False
    if isinstance(raw_value, (int, float)):
        return isinstance(raw_value, float) and math.isnan(raw_value)
    if isinstance(raw_value, str):
        normalized = raw_value.strip().lower()
        return normalized in sentinels
    return False


def classify_sentinel_text(
    field_name: str,
    raw_value: Any,
    sentinels: frozenset[str] = DEFAULT_NULL_SENTINELS,
) -> TriStateField:
    """解析文本字段为三态值。"""
    if is_null_sentinel(raw_value, sentinels):
        return TriStateField(
            name=field_name,
            state=FieldState.MISSING,
            value=None,
            raw_value=raw_value,
            reason="null_sentinel",
        )
    if isinstance(raw_value, (dict, list, tuple, set)):
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason="unsupported_container_type",
        )
    text_val = str(raw_value).strip()
    if not text_val or text_val.lower() in sentinels:
        return TriStateField(
            name=field_name,
            state=FieldState.MISSING,
            value=None,
            raw_value=raw_value,
            reason="null_sentinel",
        )
    return TriStateField(name=field_name, state=FieldState.VALID, value=text_val, raw_value=raw_value)


def classify_sentinel_float(
    field_name: str,
    raw_value: Any,
    *,
    min_value: float | None = None,
    max_value: float | None = None,
    sentinels: frozenset[str] = DEFAULT_NULL_SENTINELS,
) -> TriStateField:
    """解析浮点字段为三态值，确保空值哨兵绝不被转为 0.0。"""
    if is_null_sentinel(raw_value, sentinels):
        return TriStateField(
            name=field_name,
            state=FieldState.MISSING,
            value=None,
            raw_value=raw_value,
            reason="null_sentinel",
        )
    if isinstance(raw_value, bool):
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason="boolean_not_numeric",
        )
    try:
        cleaned = raw_value.strip().rstrip("%") if isinstance(raw_value, str) else raw_value
        numeric = float(cleaned)
    except (TypeError, ValueError):
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason="unparseable_float",
        )
    if not math.isfinite(numeric):
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason="non_finite_float",
        )
    if min_value is not None and numeric < min_value:
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason=f"below_min:{min_value}",
        )
    if max_value is not None and numeric > max_value:
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason=f"above_max:{max_value}",
        )
    return TriStateField(name=field_name, state=FieldState.VALID, value=numeric, raw_value=raw_value)


def classify_sentinel_int(
    field_name: str,
    raw_value: Any,
    *,
    min_value: int | None = None,
    max_value: int | None = None,
    sentinels: frozenset[str] = DEFAULT_NULL_SENTINELS,
) -> TriStateField:
    """解析整数字段为三态值。"""
    float_field = classify_sentinel_float(
        field_name,
        raw_value,
        min_value=float(min_value) if min_value is not None else None,
        max_value=float(max_value) if max_value is not None else None,
        sentinels=sentinels,
    )
    if not float_field.is_valid:
        return float_field
    numeric = float(float_field.value)
    rounded = round(numeric)
    if abs(numeric - rounded) > 1e-6:
        return TriStateField(
            name=field_name,
            state=FieldState.INVALID,
            value=None,
            raw_value=raw_value,
            reason="fractional_value_for_int",
        )
    return TriStateField(name=field_name, state=FieldState.VALID, value=int(rounded), raw_value=raw_value)


def aggregate_valid_metric(fields: Iterable[TriStateField]) -> dict[str, Any]:
    """对三态字段序列执行安全汇总，严格排除 MISSING 与 INVALID 行。"""
    valid_values: list[float] = []
    missing_count = 0
    invalid_count = 0
    for entry in fields:
        if entry.is_valid and entry.value is not None:
            valid_values.append(float(entry.value))
        elif entry.is_missing:
            missing_count += 1
        else:
            invalid_count += 1
    total_sum = round(sum(valid_values), 6)
    mean_val = round(total_sum / len(valid_values), 6) if valid_values else None
    return {
        "valid_count": len(valid_values),
        "missing_count": missing_count,
        "invalid_count": invalid_count,
        "sum": total_sum,
        "mean": mean_val,
    }


def _parse_timestamp_seconds(raw_ts: Any, sentinels: frozenset[str]) -> TriStateField:
    if is_null_sentinel(raw_ts, sentinels):
        return TriStateField("query_ts", FieldState.MISSING, None, raw_ts, "null_sentinel")
    if isinstance(raw_ts, bool):
        return TriStateField("query_ts", FieldState.INVALID, None, raw_ts, "boolean_ts")
    if isinstance(raw_ts, (int, float)):
        if not math.isfinite(float(raw_ts)):
            return TriStateField("query_ts", FieldState.INVALID, None, raw_ts, "non_finite_ts")
        ts_int = int(raw_ts // 1000) if abs(float(raw_ts)) > 1e11 else int(raw_ts)
        if ts_int < 1_500_000_000 or ts_int > 2_500_000_000:
            return TriStateField("query_ts", FieldState.INVALID, None, raw_ts, "ts_out_of_range")
        return TriStateField("query_ts", FieldState.VALID, ts_int, raw_ts)
    if isinstance(raw_ts, str):
        stripped = raw_ts.strip()
        if stripped.isdigit():
            return _parse_timestamp_seconds(int(stripped), sentinels)
        try:
            iso_text = stripped[:-1] + "+00:00" if stripped.endswith("Z") else stripped
            parsed_dt = datetime.fromisoformat(iso_text)
            if parsed_dt.tzinfo is None:
                parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
            return _parse_timestamp_seconds(int(parsed_dt.timestamp()), sentinels)
        except ValueError:
            return TriStateField("query_ts", FieldState.INVALID, None, raw_ts, "invalid_iso_ts")
    return TriStateField("query_ts", FieldState.INVALID, None, raw_ts, "unsupported_ts_type")


class TripContextCodec:
    """高速车主补能请求编解码与脏数据隔离器。"""

    def __init__(self, null_sentinels: Iterable[str] | None = None) -> None:
        if null_sentinels is None:
            self.sentinels = DEFAULT_NULL_SENTINELS
        else:
            self.sentinels = frozenset(item.strip().lower() for item in null_sentinels)

    def decode(self, payload: Mapping[str, Any]) -> TripParseResult:
        """解析单条补能请求；关键主键缺失或越界时返回隔离记录。"""
        raw_dict = dict(payload)
        req_field = classify_sentinel_text("request_id", raw_dict.get("request_id"), self.sentinels)
        request_id = str(req_field.value) if req_field.is_valid else "UNKNOWN_REQUEST"
        quarantine_reasons: list[str] = []

        if not req_field.is_valid:
            quarantine_reasons.append(f"request_id:{req_field.state.value}:{req_field.reason}")

        vehicle_field = classify_sentinel_text("vehicle_id", raw_dict.get("vehicle_id"), self.sentinels)
        if not vehicle_field.is_valid:
            quarantine_reasons.append(f"vehicle_id:{vehicle_field.state.value}:{vehicle_field.reason}")

        corridor_field = classify_sentinel_text("corridor_id", raw_dict.get("corridor_id"), self.sentinels)
        if not corridor_field.is_valid:
            quarantine_reasons.append(f"corridor_id:{corridor_field.state.value}:{corridor_field.reason}")

        km_field = classify_sentinel_float(
            "current_km_post",
            raw_dict.get("current_km_post"),
            min_value=0.0,
            max_value=5000.0,
            sentinels=self.sentinels,
        )
        if not km_field.is_valid:
            quarantine_reasons.append(f"current_km_post:{km_field.state.value}:{km_field.reason}")

        ts_field = _parse_timestamp_seconds(raw_dict.get("query_ts"), self.sentinels)
        if not ts_field.is_valid:
            quarantine_reasons.append(f"query_ts:{ts_field.state.value}:{ts_field.reason}")

        dir_field = classify_sentinel_text("direction", raw_dict.get("direction", "UPBOUND"), self.sentinels)
        direction = str(dir_field.value).upper() if dir_field.is_valid else "UPBOUND"
        if direction not in VALID_DIRECTIONS:
            quarantine_reasons.append(f"direction:INVALID:{direction}")

        soc_field = classify_sentinel_float(
            "soc_pct",
            raw_dict.get("soc_pct"),
            min_value=0.0,
            max_value=100.0,
            sentinels=self.sentinels,
        )
        target_soc_field = classify_sentinel_float(
            "target_soc_pct",
            raw_dict.get("target_soc_pct"),
            min_value=10.0,
            max_value=100.0,
            sentinels=self.sentinels,
        )
        battery_field = classify_sentinel_float(
            "battery_kwh",
            raw_dict.get("battery_kwh"),
            min_value=20.0,
            max_value=200.0,
            sentinels=self.sentinels,
        )
        voltage_field = classify_sentinel_float(
            "vehicle_voltage_v",
            raw_dict.get("vehicle_voltage_v"),
            min_value=250.0,
            max_value=1200.0,
            sentinels=self.sentinels,
        )
        pref_power_field = classify_sentinel_float(
            "preferred_power_kw",
            raw_dict.get("preferred_power_kw"),
            min_value=30.0,
            max_value=800.0,
            sentinels=self.sentinels,
        )
        detour_field = classify_sentinel_float(
            "max_detour_km",
            raw_dict.get("max_detour_km"),
            min_value=0.0,
            max_value=80.0,
            sentinels=self.sentinels,
        )
        temp_field = classify_sentinel_float(
            "ambient_temp_c",
            raw_dict.get("ambient_temp_c"),
            min_value=-50.0,
            max_value=70.0,
            sentinels=self.sentinels,
        )

        if soc_field.is_invalid:
            quarantine_reasons.append(f"soc_pct:INVALID:{soc_field.reason}")

        if quarantine_reasons:
            return TripParseResult(
                context=None,
                quarantined=QuarantinedTripRecord(
                    request_id=request_id,
                    reasons=tuple(quarantine_reasons),
                    raw_payload=raw_dict,
                ),
            )

        optional_fields = (
            soc_field,
            target_soc_field,
            battery_field,
            voltage_field,
            pref_power_field,
            detour_field,
            temp_field,
        )
        sentinel_hits = tuple(item.name for item in optional_fields if item.is_missing)
        invalid_optionals = tuple(item.name for item in optional_fields if item.is_invalid)

        raw_holiday = raw_dict.get("is_holiday_peak", False)
        if isinstance(raw_holiday, str):
            is_holiday = raw_holiday.strip().lower() in {"1", "true", "yes", "y", "是"}
        else:
            is_holiday = bool(raw_holiday)

        context = TripContext(
            request_id=request_id,
            vehicle_id=str(vehicle_field.value),
            corridor_id=str(corridor_field.value).upper(),
            current_km_post=float(km_field.value),
            direction=direction,
            query_ts=int(ts_field.value),
            soc_pct=soc_field,
            target_soc_pct=target_soc_field,
            battery_kwh=battery_field,
            vehicle_voltage_v=voltage_field,
            preferred_power_kw=pref_power_field,
            max_detour_km=detour_field,
            ambient_temp_c=temp_field,
            is_holiday_peak=is_holiday,
            sentinel_fields=sentinel_hits,
            invalid_optional_fields=invalid_optionals,
        )
        return TripParseResult(context=context, quarantined=None)

    def decode_batch(self, payloads: Iterable[Mapping[str, Any]]) -> TripBatchSummary:
        """批量解析并计算严格剔除空值哨兵后的业务聚合指标。"""
        accepted_contexts: list[TripContext] = []
        quarantined_records: list[QuarantinedTripRecord] = []
        sentinel_counter: dict[str, int] = {}
        total_records = 0

        for payload in payloads:
            total_records += 1
            result = self.decode(payload)
            if result.accepted and result.context is not None:
                accepted_contexts.append(result.context)
                for field_name in result.context.sentinel_fields:
                    sentinel_counter[field_name] = sentinel_counter.get(field_name, 0) + 1
            elif result.quarantined is not None:
                quarantined_records.append(result.quarantined)

        soc_agg = aggregate_valid_metric(ctx.soc_pct for ctx in accepted_contexts)
        battery_agg = aggregate_valid_metric(ctx.battery_kwh for ctx in accepted_contexts)
        return TripBatchSummary(
            total_records=total_records,
            accepted_count=len(accepted_contexts),
            quarantined_count=len(quarantined_records),
            sentinel_field_hits=sentinel_counter,
            valid_soc_count=int(soc_agg["valid_count"]),
            mean_valid_soc_pct=soc_agg["mean"],
            sum_valid_battery_kwh=float(battery_agg["sum"]),
            valid_battery_count=int(battery_agg["valid_count"]),
            contexts=tuple(accepted_contexts),
            quarantined=tuple(quarantined_records),
        )
