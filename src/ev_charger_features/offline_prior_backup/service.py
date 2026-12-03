"""桩群遥测断流先验回退服务：严格按历史时间窗拟合，防止未来数据穿越。"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Sequence

from ev_charger_features.telemetry_snapshot_db import (
    StationProfile,
    StoredTelemetrySnapshot,
    TelemetrySnapshotDB,
)

from .contracts import (
    DegradeReasonCode,
    HistoricalPriorEstimate,
    PriorLevel,
    ResolvedStationFeatures,
    TelemetrySequencePoint,
)


def extract_hour_bucket(epoch_seconds: int) -> int:
    """按 UTC+8 城际高速出行时区提取 0..23 小时桶。"""
    local_ts = int(epoch_seconds) + 8 * 3600
    dt_obj = datetime.fromtimestamp(local_ts, tz=timezone.utc)
    return int(dt_obj.hour)


def _safe_mean(values: Sequence[float], default_value: float) -> float:
    if not values:
        return round(default_value, 4)
    return round(sum(values) / len(values), 4)


def _p75_or_mean(values: Sequence[float], default_value: float) -> float:
    if not values:
        return round(default_value, 4)
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(0.75 * (len(ordered) - 1)))
    return round(0.5 * (sum(ordered) / len(ordered)) + 0.5 * ordered[idx], 4)


class OfflinePriorBackupService:
    """在实时遥测断流、过期或哨兵缺失时，基于严格历史时间窗回退到先验特征。"""

    def __init__(
        self,
        snapshot_db: TelemetrySnapshotDB,
        *,
        stale_ttl_seconds: int = 600,
        sequence_lookback_seconds: int = 3600,
        max_sequence_points: int = 8,
    ) -> None:
        self._db = snapshot_db
        self.stale_ttl_seconds = max(60, int(stale_ttl_seconds))
        self.sequence_lookback_seconds = max(300, int(sequence_lookback_seconds))
        self.max_sequence_points = max(1, int(max_sequence_points))

    def compute_historical_prior(
        self,
        profile: StationProfile,
        *,
        as_of_ts: int,
        is_holiday_peak: bool = False,
    ) -> HistoricalPriorEstimate:
        """仅使用 event_ts < as_of_ts 的历史有效观测计算多级时段先验。"""
        target_hour = extract_hour_bucket(as_of_ts)
        station_history = self._db.query_historical_snapshots_before(
            as_of_ts=as_of_ts,
            station_id=profile.station_id,
        )
        station_same_hour = [
            snap for snap in station_history
            if abs(extract_hour_bucket(snap.event_ts) - target_hour) <= 1
        ]
        if station_same_hour:
            return self._aggregate_prior(
                profile,
                station_same_hour,
                target_hour=target_hour,
                prior_level=PriorLevel.STATION_HOUR_PRIOR,
                cutoff_ts=as_of_ts,
                is_holiday_peak=is_holiday_peak,
            )

        corridor_history = self._db.query_historical_snapshots_before(
            as_of_ts=as_of_ts,
            corridor_id=profile.corridor_id,
        )
        corridor_same_hour = [
            snap for snap in corridor_history
            if abs(extract_hour_bucket(snap.event_ts) - target_hour) <= 1
        ]
        if corridor_same_hour:
            return self._aggregate_prior(
                profile,
                corridor_same_hour,
                target_hour=target_hour,
                prior_level=PriorLevel.CORRIDOR_HOUR_PRIOR,
                cutoff_ts=as_of_ts,
                is_holiday_peak=is_holiday_peak,
            )

        if station_history:
            return self._aggregate_prior(
                profile,
                station_history,
                target_hour=target_hour,
                prior_level=PriorLevel.STATION_ALL_HOUR_PRIOR,
                cutoff_ts=as_of_ts,
                is_holiday_peak=is_holiday_peak,
            )

        holiday_queue = 3.5 if is_holiday_peak else 1.5
        conservative_free = max(1.0, round(profile.total_connectors * (0.25 if is_holiday_peak else 0.40), 2))
        conservative_power = round(profile.rated_power_kw * 0.65, 2)
        return HistoricalPriorEstimate(
            station_id=profile.station_id,
            corridor_id=profile.corridor_id,
            target_hour=target_hour,
            prior_level=PriorLevel.GLOBAL_CONSERVATIVE_PRIOR,
            cutoff_ts=as_of_ts,
            sample_count=0,
            expected_available_connectors=conservative_free,
            expected_queued_vehicles=holiday_queue,
            expected_live_power_kw=conservative_power,
            expected_ambient_temp_c=20.0,
            max_observed_event_ts=None,
        )

    def _aggregate_prior(
        self,
        profile: StationProfile,
        snapshots: Sequence[StoredTelemetrySnapshot],
        *,
        target_hour: int,
        prior_level: PriorLevel,
        cutoff_ts: int,
        is_holiday_peak: bool,
    ) -> HistoricalPriorEstimate:
        strict_past = [snap for snap in snapshots if snap.event_ts < cutoff_ts]
        avail_vals = [float(snap.available_connectors) for snap in strict_past if snap.available_connectors is not None]
        queue_vals = [float(snap.queued_vehicles) for snap in strict_past if snap.queued_vehicles is not None]
        power_vals = [float(snap.live_power_kw) for snap in strict_past if snap.live_power_kw is not None]
        temp_vals = [float(snap.ambient_temp_c) for snap in strict_past if snap.ambient_temp_c is not None]

        holiday_queue_mult = 1.35 if is_holiday_peak else 1.0
        holiday_free_mult = 0.80 if is_holiday_peak else 1.0

        base_avail = _safe_mean(avail_vals, profile.total_connectors * 0.35)
        exp_avail = round(min(float(profile.total_connectors), max(0.0, base_avail * holiday_free_mult)), 4)
        exp_queue = round(_p75_or_mean(queue_vals, 1.5) * holiday_queue_mult, 4)
        exp_power = round(min(profile.rated_power_kw, _safe_mean(power_vals, profile.rated_power_kw * 0.72)), 4)
        exp_temp = _safe_mean(temp_vals, 20.0)
        max_ts = max((snap.event_ts for snap in strict_past), default=None)

        return HistoricalPriorEstimate(
            station_id=profile.station_id,
            corridor_id=profile.corridor_id,
            target_hour=target_hour,
            prior_level=prior_level,
            cutoff_ts=cutoff_ts,
            sample_count=len(strict_past),
            expected_available_connectors=exp_avail,
            expected_queued_vehicles=exp_queue,
            expected_live_power_kw=exp_power,
            expected_ambient_temp_c=exp_temp,
            max_observed_event_ts=max_ts,
        )

    def _build_sequence_points(
        self,
        profile: StationProfile,
        *,
        as_of_ts: int,
        prior: HistoricalPriorEstimate,
    ) -> tuple[tuple[TelemetrySequencePoint, ...], int]:
        window_start = as_of_ts - self.sequence_lookback_seconds
        window_snaps = self._db.query_window_snapshots(
            profile.station_id,
            start_ts=window_start,
            end_ts=as_of_ts,
            include_expired=False,
            strict_before_end=False,
        )
        recent = window_snaps[-self.max_sequence_points :]
        late_count = sum(1 for snap in recent if snap.is_late)
        points: list[TelemetrySequencePoint] = []
        denom = max(1, profile.total_connectors)
        for snap in recent:
            avail_val = float(snap.available_connectors) if snap.available_connectors is not None else prior.expected_available_connectors
            queue_val = float(snap.queued_vehicles) if snap.queued_vehicles is not None else prior.expected_queued_vehicles
            power_val = float(snap.live_power_kw) if snap.live_power_kw is not None else prior.expected_live_power_kw
            fault_ratio = min(1.0, len(snap.fault_codes) / float(denom))
            points.append(
                TelemetrySequencePoint(
                    event_ts=snap.event_ts,
                    available_ratio=round(max(0.0, min(1.0, avail_val / float(denom))), 4),
                    queued_vehicles=round(max(0.0, queue_val), 4),
                    live_power_kw=round(max(0.0, power_val), 4),
                    fault_ratio=round(fault_ratio, 4),
                    is_late_frame=snap.is_late,
                )
            )
        if not points:
            points.append(
                TelemetrySequencePoint(
                    event_ts=as_of_ts,
                    available_ratio=round(max(0.0, min(1.0, prior.expected_available_connectors / float(denom))), 4),
                    queued_vehicles=round(prior.expected_queued_vehicles, 4),
                    live_power_kw=round(prior.expected_live_power_kw, 4),
                    fault_ratio=0.0,
                    is_late_frame=False,
                )
            )
        return tuple(points), late_count

    def resolve_station_features(
        self,
        profile: StationProfile,
        *,
        as_of_ts: int,
        is_holiday_peak: bool = False,
        default_schema_version: str = "v3",
        default_config_hash: str = "prior_only",
    ) -> ResolvedStationFeatures:
        """解析单站在线特征：实时新鲜则直接使用，断流/过期/缺失字段时自动安全回退历史先验。"""
        latest = self._db.get_latest_snapshot_at(profile.station_id, as_of_ts)
        prior = self.compute_historical_prior(profile, as_of_ts=as_of_ts, is_holiday_peak=is_holiday_peak)
        sequence_points, late_count = self._build_sequence_points(profile, as_of_ts=as_of_ts, prior=prior)

        if latest is None:
            return ResolvedStationFeatures(
                station_id=profile.station_id,
                station_name=profile.station_name,
                corridor_id=profile.corridor_id,
                km_post=profile.km_post,
                direction=profile.direction,
                detour_km=profile.detour_km,
                total_connectors=profile.total_connectors,
                rated_power_kw=profile.rated_power_kw,
                voltage_v=profile.voltage_v,
                available_connectors=prior.expected_available_connectors,
                queued_vehicles=prior.expected_queued_vehicles,
                live_power_kw=prior.expected_live_power_kw,
                ambient_temp_c=prior.expected_ambient_temp_c,
                fault_codes=(),
                fallback_used=True,
                degrade_reason=DegradeReasonCode.TELEMETRY_MISSING,
                prior_level=prior.prior_level,
                prior_sample_count=prior.sample_count,
                prior_cutoff_ts=as_of_ts,
                latest_event_ts=None,
                telemetry_age_seconds=None,
                source_schema_version=default_schema_version,
                config_hash=default_config_hash,
                frame_digest="prior_fallback_missing",
                late_frame_count=late_count,
                sequence_points=sequence_points,
            )

        age_seconds = max(0, int(as_of_ts) - int(latest.event_ts))
        if age_seconds > self.stale_ttl_seconds:
            return ResolvedStationFeatures(
                station_id=profile.station_id,
                station_name=profile.station_name,
                corridor_id=profile.corridor_id,
                km_post=profile.km_post,
                direction=profile.direction,
                detour_km=profile.detour_km,
                total_connectors=profile.total_connectors,
                rated_power_kw=profile.rated_power_kw,
                voltage_v=profile.voltage_v,
                available_connectors=prior.expected_available_connectors,
                queued_vehicles=prior.expected_queued_vehicles,
                live_power_kw=prior.expected_live_power_kw,
                ambient_temp_c=prior.expected_ambient_temp_c,
                fault_codes=latest.fault_codes,
                fallback_used=True,
                degrade_reason=DegradeReasonCode.TELEMETRY_STALE,
                prior_level=prior.prior_level,
                prior_sample_count=prior.sample_count,
                prior_cutoff_ts=as_of_ts,
                latest_event_ts=latest.event_ts,
                telemetry_age_seconds=age_seconds,
                source_schema_version=latest.source_schema_version,
                config_hash=latest.config_hash,
                frame_digest=latest.frame_digest,
                late_frame_count=late_count,
                sequence_points=sequence_points,
            )

        missing_core = (
            latest.available_connectors is None
            or latest.queued_vehicles is None
            or latest.live_power_kw is None
        )
        avail_val = float(latest.available_connectors) if latest.available_connectors is not None else prior.expected_available_connectors
        queue_val = float(latest.queued_vehicles) if latest.queued_vehicles is not None else prior.expected_queued_vehicles
        power_val = float(latest.live_power_kw) if latest.live_power_kw is not None else prior.expected_live_power_kw
        temp_val = float(latest.ambient_temp_c) if latest.ambient_temp_c is not None else prior.expected_ambient_temp_c
        total_conn = latest.total_connectors if latest.total_connectors is not None else profile.total_connectors
        rated_kw = latest.rated_power_kw if latest.rated_power_kw is not None else profile.rated_power_kw

        if missing_core:
            reason = DegradeReasonCode.TELEMETRY_PARTIAL_SENTINEL
            used_prior_level = prior.prior_level
            fallback_used = True
        elif latest.is_late or late_count > 0:
            reason = DegradeReasonCode.LIVE_WITH_LATE_FRAME
            used_prior_level = PriorLevel.NONE
            fallback_used = False
        else:
            reason = DegradeReasonCode.LIVE_OK
            used_prior_level = PriorLevel.NONE
            fallback_used = False

        return ResolvedStationFeatures(
            station_id=profile.station_id,
            station_name=profile.station_name,
            corridor_id=profile.corridor_id,
            km_post=profile.km_post,
            direction=profile.direction,
            detour_km=profile.detour_km,
            total_connectors=total_conn,
            rated_power_kw=rated_kw,
            voltage_v=latest.voltage_v,
            available_connectors=round(avail_val, 4),
            queued_vehicles=round(queue_val, 4),
            live_power_kw=round(power_val, 4),
            ambient_temp_c=round(temp_val, 4),
            fault_codes=latest.fault_codes,
            fallback_used=fallback_used,
            degrade_reason=reason,
            prior_level=used_prior_level,
            prior_sample_count=prior.sample_count if fallback_used else 0,
            prior_cutoff_ts=as_of_ts,
            latest_event_ts=latest.event_ts,
            telemetry_age_seconds=age_seconds,
            source_schema_version=latest.source_schema_version,
            config_hash=latest.config_hash,
            frame_digest=latest.frame_digest,
            late_frame_count=late_count,
            sequence_points=sequence_points,
        )
