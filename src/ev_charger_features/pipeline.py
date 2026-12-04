"""端到端高速快充桩特征兼容、先验回退与推荐排序 DAG 编排器。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from ev_charger_features.charge_serve_audit import (
    AtomicExportManifest,
    AuditHealthSummary,
    ChargeServeAuditStore,
    ServeAuditReceipt,
)
from ev_charger_features.dispute_review import (
    DisputeReviewOutcome,
    DisputeReviewReceipt,
    DisputeReviewService,
    DisputeReviewStore,
    ReviewAdjudicationPolicy,
    ReviewRerunError,
)
from ev_charger_features.offline_prior_backup import (
    OfflinePriorBackupService,
    ResolvedStationFeatures,
)
from ev_charger_features.queue_wait_predictor import QueueWaitPredictor
from ev_charger_features.schema_version_bridge import SchemaVersionBridge
from ev_charger_features.station_order_engine import RankingResult, StationOrderEngine
from ev_charger_features.telemetry_snapshot_db import (
    StationProfile,
    TelemetryIngestReceipt,
    TelemetryRetractionReceipt,
    TelemetrySnapshotDB,
)
from ev_charger_features.trip_context_codec import (
    QuarantinedTripRecord,
    TripContext,
    TripContextCodec,
)

from .config_loader import RuntimeSettings, load_runtime_settings


@dataclass(frozen=True)
class RecommendationOutcome:
    """单次推荐请求的完整返回对象（正常放行或脏请求隔离）。"""

    accepted: bool
    trip_context: TripContext | None
    quarantined: QuarantinedTripRecord | None
    ranking: RankingResult | None
    audit_receipt: ServeAuditReceipt | None
    resolved_features: tuple[ResolvedStationFeatures, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        if not self.accepted:
            return {
                "accepted": False,
                "quarantined": self.quarantined.to_dict() if self.quarantined else None,
            }
        return {
            "accepted": True,
            "trip_context": self.trip_context.to_dict() if self.trip_context else None,
            "ranking": self.ranking.to_dict() if self.ranking else None,
            "audit_receipt": self.audit_receipt.to_dict() if self.audit_receipt else None,
        }


class ChargerRecommendationPipeline:
    """串联 M1..M7 全部独立业务模块的在线特征与推荐主控服务。"""

    def __init__(self, settings: RuntimeSettings) -> None:
        self.settings = settings
        self.trip_codec = TripContextCodec(null_sentinels=settings.schema_registry.get("null_sentinels"))
        self.schema_bridge = SchemaVersionBridge.from_config_dict(settings.schema_registry)
        self.snapshot_db = TelemetrySnapshotDB(
            settings.telemetry_db_path,
            allowed_lateness_seconds=settings.allowed_lateness_seconds,
        )
        self.prior_backup = OfflinePriorBackupService(
            self.snapshot_db,
            stale_ttl_seconds=settings.telemetry_stale_ttl_seconds,
        )
        self.wait_predictor = QueueWaitPredictor.from_policy_dict(settings.ranking_policy)
        self.order_engine = StationOrderEngine.from_policy_dict(settings.ranking_policy)
        self.audit_store = ChargeServeAuditStore(settings.audit_db_path)
        self.review_store = DisputeReviewStore(settings.audit_db_path)
        self.review_service = DisputeReviewService(
            audit_store=self.audit_store,
            review_store=self.review_store,
            snapshot_db=self.snapshot_db,
            adjudication_policy=ReviewAdjudicationPolicy.from_policy_dict(settings.ranking_policy),
        )

    @classmethod
    def from_dirs(
        cls,
        *,
        config_dir: str | Path | None = None,
        data_dir: str | Path | None = None,
        sample_data_dir: str | Path | None = None,
    ) -> "ChargerRecommendationPipeline":
        settings = load_runtime_settings(
            config_dir=config_dir,
            data_dir=data_dir,
            sample_data_dir=sample_data_dir,
        )
        return cls(settings=settings)

    def register_stations(self, station_dicts: Iterable[Mapping[str, Any]]) -> int:
        profiles = [
            StationProfile(
                station_id=str(item["station_id"]).upper(),
                station_name=str(item["station_name"]),
                corridor_id=str(item["corridor_id"]).upper(),
                km_post=float(item["km_post"]),
                direction=str(item.get("direction", "UPBOUND")).upper(),
                detour_km=float(item.get("detour_km", 0.5)),
                total_connectors=int(item.get("total_connectors", 8)),
                rated_power_kw=float(item.get("rated_power_kw", 180.0)),
                voltage_v=float(item.get("voltage_v", 800.0)),
                operator_name=str(item.get("operator_name", "IntercityChargeGrid")),
            )
            for item in station_dicts
        ]
        return self.snapshot_db.upsert_stations(profiles)

    def ingest_telemetry_batch(
        self,
        raw_records: Iterable[Mapping[str, Any]],
        *,
        upstream_digest: str = "live_stream_v1",
        ingested_ts: int | None = None,
    ) -> dict[str, Any]:
        """批量桥接多版本遥测并写入 WAL 快照库，记录迟到帧与非法隔离统计。"""
        receipts: list[TelemetryIngestReceipt] = []
        rejected: list[dict[str, Any]] = []
        cache_hits = 0

        for idx, record in enumerate(raw_records):
            try:
                bridged = self.schema_bridge.bridge(record, upstream_digest=upstream_digest)
                if bridged.cache_hit:
                    cache_hits += 1
                receipt = self.snapshot_db.ingest_frame(bridged.frame, ingested_ts=ingested_ts)
                receipts.append(receipt)
            except (KeyError, TypeError, ValueError) as exc:
                rejected.append({"index": idx, "error": str(exc), "payload": dict(record)})

        on_time = sum(1 for item in receipts if item.arrival_status.value == "ON_TIME")
        late_accepted = sum(1 for item in receipts if item.arrival_status.value == "LATE_ACCEPTED")
        late_expired = sum(1 for item in receipts if item.arrival_status.value == "LATE_EXPIRED")
        return {
            "ingested_count": len(receipts),
            "rejected_count": len(rejected),
            "on_time_count": on_time,
            "late_accepted_count": late_accepted,
            "late_expired_count": late_expired,
            "bridge_cache_hits": cache_hits,
            "config_hash": self.schema_bridge.config_hash,
            "receipts": [item.to_dict() for item in receipts],
            "rejected": rejected,
        }

    def recommend(
        self,
        trip_payload: Mapping[str, Any],
        *,
        top_k: int | None = None,
        persist_audit: bool = True,
    ) -> RecommendationOutcome:
        """执行从车主请求解析到精排与审计回执的完整推荐流水线。"""
        parsed = self.trip_codec.decode(trip_payload)
        if not parsed.accepted or parsed.context is None:
            return RecommendationOutcome(
                accepted=False,
                trip_context=None,
                quarantined=parsed.quarantined,
                ranking=None,
                audit_receipt=None,
            )

        trip = parsed.context
        profiles = self.snapshot_db.list_stations(corridor_id=trip.corridor_id, direction=trip.direction)
        if not profiles:
            profiles = self.snapshot_db.list_stations(corridor_id=trip.corridor_id)

        resolved_list = [
            self.prior_backup.resolve_station_features(
                profile,
                as_of_ts=trip.query_ts,
                is_holiday_peak=trip.is_holiday_peak,
                default_schema_version=self.schema_bridge.active_schema_version,
                default_config_hash=self.schema_bridge.config_hash,
            )
            for profile in profiles
        ]
        predictions = self.wait_predictor.predict_batch(trip, resolved_list)
        ranking = self.order_engine.rank_stations(trip, resolved_list, predictions, top_k=top_k)

        audit_receipt = None
        if persist_audit:
            audit_receipt = self.audit_store.record_serve(
                trip,
                ranking,
                active_schema_version=self.schema_bridge.active_schema_version,
                config_hash=self.schema_bridge.config_hash,
                served_ts=trip.query_ts,
                trip_payload=trip_payload,
            )

        return RecommendationOutcome(
            accepted=True,
            trip_context=trip,
            quarantined=None,
            ranking=ranking,
            audit_receipt=audit_receipt,
            resolved_features=tuple(resolved_list),
        )

    def list_stations(self, corridor_id: str | None = None) -> list[dict[str, Any]]:
        return [profile.to_dict() for profile in self.snapshot_db.list_stations(corridor_id=corridor_id)]

    def retract_telemetry(
        self,
        *,
        snapshot_ids: Iterable[int] | None = None,
        frame_digests: Iterable[str] | None = None,
        reason: str = "",
        retracted_by: str = "api",
    ) -> TelemetryRetractionReceipt:
        """撤回一批错报遥测快照，撤回后不再参与实时特征、窗口序列与历史先验。"""
        return self.snapshot_db.retract_snapshots(
            snapshot_ids=snapshot_ids,
            frame_digests=frame_digests,
            reason=reason,
            retracted_by=retracted_by,
        )

    def review_receipt(
        self,
        *,
        dispute_id: str,
        original_receipt_id: str,
        reason: str = "",
        pre_commit_hook: Any = None,
    ) -> DisputeReviewOutcome:
        """从既有推荐回执发起争议复核，另出一份说明排序变化的复核回执。"""

        def _rerun(trip_payload: Mapping[str, Any], top_k: int) -> RankingResult:
            outcome = self.recommend(trip_payload, top_k=top_k, persist_audit=False)
            if not outcome.accepted or outcome.ranking is None:
                raise ReviewRerunError("original trip payload no longer yields an accepted ranking")
            return outcome.ranking

        return self.review_service.review_receipt(
            dispute_id=dispute_id,
            original_receipt_id=original_receipt_id,
            reason=reason,
            rerun_fn=_rerun,
            pre_commit_hook=pre_commit_hook,
        )

    def get_dispute_review(
        self,
        *,
        dispute_id: str | None = None,
        review_id: str | None = None,
    ) -> DisputeReviewReceipt | None:
        return self.review_service.get_review(dispute_id=dispute_id, review_id=review_id)

    def list_dispute_reviews(
        self,
        *,
        original_receipt_id: str | None = None,
        limit: int = 50,
    ) -> list[DisputeReviewReceipt]:
        return self.review_service.list_reviews(original_receipt_id=original_receipt_id, limit=limit)

    def audit_health(self) -> AuditHealthSummary:
        return self.audit_store.summarize_health()

    def export_audit_snapshot(
        self,
        output_path: str | Path,
        *,
        corridor_id: str | None = None,
        limit: int = 200,
    ) -> AtomicExportManifest:
        return self.audit_store.export_receipts_atomic_json(
            output_path,
            corridor_id=corridor_id,
            limit=limit,
        )

    def health_status(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "active_schema_version": self.schema_bridge.active_schema_version,
            "config_hash": self.schema_bridge.config_hash,
            "feature_graph_topo": list(self.schema_bridge.topo_order),
            "telemetry_journal_mode": self.snapshot_db.journal_mode(),
            "audit_journal_mode": self.audit_store.journal_mode(),
            "telemetry_counts": self.snapshot_db.count_snapshots(),
            "evidence_version": self.snapshot_db.current_evidence_version(),
            "dispute_review_count": self.review_store.count_reviews(),
            "bridge_cache": self.schema_bridge.cache_stats().to_dict(),
            "audit_health": self.audit_store.summarize_health().to_dict(),
        }
