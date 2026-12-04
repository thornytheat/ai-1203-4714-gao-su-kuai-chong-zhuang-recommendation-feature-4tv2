"""SQLite WAL 推荐服务审计回执库与原子 JSON 快照导出服务。"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
from typing import Any, Mapping

from ev_charger_features.station_order_engine import RankingResult
from ev_charger_features.trip_context_codec import TripContext

from .contracts import (
    AtomicExportManifest,
    AuditHealthSummary,
    ServeAuditReceipt,
    ServeRankAuditItem,
)


def write_json_atomic(target_path: str | Path, payload: Any) -> tuple[str, int]:
    """通过同目录临时文件 + fsync + os.replace 原子写入 JSON，返回 (sha256, byte_size)。"""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    digest = hashlib.sha256(serialized).hexdigest()

    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(str(tmp_path), str(dest))
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return digest, len(serialized)


def _build_snapshot_digest(ranking: RankingResult, active_schema_version: str, config_hash: str) -> str:
    material = {
        "request_id": ranking.request_id,
        "active_schema_version": active_schema_version,
        "config_hash": config_hash,
        "policy_version": ranking.policy_version,
        "frames": [
            {
                "rank": cand.rank,
                "station_id": cand.station_id,
                "frame_digest": cand.frame_digest,
                "degrade_reason": cand.degrade_reason,
                "ood_rejected": cand.ood_rejected,
            }
            for cand in ranking.candidates
        ],
    }
    encoded = json.dumps(material, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class ChargeServeAuditStore:
    """管理推荐服务回执落盘、血缘回放与原子快照导出的 WAL 审计库。"""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS serve_receipts (
                    receipt_id TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL,
                    vehicle_id TEXT NOT NULL,
                    corridor_id TEXT NOT NULL,
                    served_ts INTEGER NOT NULL,
                    active_schema_version TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    policy_version TEXT NOT NULL,
                    feature_snapshot_digest TEXT NOT NULL,
                    total_evaluated INTEGER NOT NULL,
                    released_count INTEGER NOT NULL,
                    ood_rejected_count INTEGER NOT NULL,
                    fallback_station_count INTEGER NOT NULL,
                    late_telemetry_station_count INTEGER NOT NULL,
                    degrade_reason_counts_json TEXT NOT NULL,
                    trip_sentinel_fields_json TEXT NOT NULL,
                    trip_payload_json TEXT NOT NULL DEFAULT '{}'
                );

                CREATE TABLE IF NOT EXISTS serve_rank_items (
                    item_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    receipt_id TEXT NOT NULL,
                    rank INTEGER NOT NULL,
                    station_id TEXT NOT NULL,
                    station_name TEXT NOT NULL,
                    calibrated_confidence REAL NOT NULL,
                    expected_wait_minutes REAL NOT NULL,
                    effective_power_kw REAL NOT NULL,
                    release_allowed INTEGER NOT NULL,
                    ood_rejected INTEGER NOT NULL,
                    ood_reasons_json TEXT NOT NULL,
                    fallback_used INTEGER NOT NULL,
                    degrade_reason TEXT NOT NULL,
                    prior_level TEXT NOT NULL,
                    source_schema_version TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    frame_digest TEXT NOT NULL,
                    late_frame_count INTEGER NOT NULL,
                    FOREIGN KEY (receipt_id) REFERENCES serve_receipts(receipt_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_receipts_served_ts
                    ON serve_receipts (served_ts DESC, receipt_id DESC);
                CREATE INDEX IF NOT EXISTS idx_rank_items_receipt
                    ON serve_rank_items (receipt_id, rank ASC);
                """
            )
            self._ensure_trip_payload_column(conn)

    @staticmethod
    def _ensure_trip_payload_column(conn: sqlite3.Connection) -> None:
        """为既有库补齐 trip_payload_json 列（争议复核需回放原始请求载荷）。"""
        columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(serve_receipts)").fetchall()}
        if "trip_payload_json" not in columns:
            conn.execute("ALTER TABLE serve_receipts ADD COLUMN trip_payload_json TEXT NOT NULL DEFAULT '{}'")

    def journal_mode(self) -> str:
        with self._connect() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def record_serve(
        self,
        trip: TripContext,
        ranking: RankingResult,
        *,
        active_schema_version: str,
        config_hash: str,
        served_ts: int | None = None,
        trip_payload: Mapping[str, Any] | None = None,
    ) -> ServeAuditReceipt:
        """将一次精排结果及特征血缘写入 WAL 数据库并返回回执。"""
        now_ts = int(served_ts) if served_ts is not None else int(time.time())
        snapshot_digest = _build_snapshot_digest(ranking, active_schema_version, config_hash)
        receipt_seed = f"{trip.request_id}:{now_ts}:{snapshot_digest[:16]}"
        receipt_id = "rcpt_" + hashlib.sha256(receipt_seed.encode("utf-8")).hexdigest()[:16]
        payload_dict = dict(trip_payload) if trip_payload else {}

        degrade_counts: dict[str, int] = {}
        audit_items: list[ServeRankAuditItem] = []
        for cand in ranking.candidates:
            degrade_counts[cand.degrade_reason] = degrade_counts.get(cand.degrade_reason, 0) + 1
            audit_items.append(
                ServeRankAuditItem(
                    rank=cand.rank,
                    station_id=cand.station_id,
                    station_name=cand.station_name,
                    calibrated_confidence=cand.calibrated_confidence,
                    expected_wait_minutes=cand.expected_wait_minutes,
                    effective_power_kw=cand.effective_power_kw,
                    release_allowed=cand.release_allowed,
                    ood_rejected=cand.ood_rejected,
                    ood_reasons=cand.ood_assessment.reasons,
                    fallback_used=cand.fallback_used,
                    degrade_reason=cand.degrade_reason,
                    prior_level=cand.prior_level,
                    source_schema_version=cand.source_schema_version,
                    config_hash=cand.config_hash,
                    frame_digest=cand.frame_digest,
                    late_frame_count=cand.late_frame_count,
                )
            )

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO serve_receipts (
                    receipt_id, request_id, vehicle_id, corridor_id, served_ts,
                    active_schema_version, config_hash, policy_version, feature_snapshot_digest,
                    total_evaluated, released_count, ood_rejected_count,
                    fallback_station_count, late_telemetry_station_count,
                    degrade_reason_counts_json, trip_sentinel_fields_json, trip_payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt_id,
                    trip.request_id,
                    trip.vehicle_id,
                    trip.corridor_id,
                    now_ts,
                    active_schema_version,
                    config_hash,
                    ranking.policy_version,
                    snapshot_digest,
                    ranking.total_evaluated,
                    ranking.released_count,
                    ranking.ood_rejected_count,
                    ranking.fallback_station_count,
                    ranking.late_telemetry_station_count,
                    json.dumps(degrade_counts, ensure_ascii=False, sort_keys=True),
                    json.dumps(list(trip.sentinel_fields), ensure_ascii=False),
                    json.dumps(payload_dict, ensure_ascii=False, sort_keys=True),
                ),
            )
            for item in audit_items:
                conn.execute(
                    """
                    INSERT INTO serve_rank_items (
                        receipt_id, rank, station_id, station_name,
                        calibrated_confidence, expected_wait_minutes, effective_power_kw,
                        release_allowed, ood_rejected, ood_reasons_json,
                        fallback_used, degrade_reason, prior_level,
                        source_schema_version, config_hash, frame_digest, late_frame_count
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        receipt_id,
                        item.rank,
                        item.station_id,
                        item.station_name,
                        item.calibrated_confidence,
                        item.expected_wait_minutes,
                        item.effective_power_kw,
                        1 if item.release_allowed else 0,
                        1 if item.ood_rejected else 0,
                        json.dumps(list(item.ood_reasons), ensure_ascii=False),
                        1 if item.fallback_used else 0,
                        item.degrade_reason,
                        item.prior_level,
                        item.source_schema_version,
                        item.config_hash,
                        item.frame_digest,
                        item.late_frame_count,
                    ),
                )

        return ServeAuditReceipt(
            receipt_id=receipt_id,
            request_id=trip.request_id,
            vehicle_id=trip.vehicle_id,
            corridor_id=trip.corridor_id,
            served_ts=now_ts,
            active_schema_version=active_schema_version,
            config_hash=config_hash,
            policy_version=ranking.policy_version,
            feature_snapshot_digest=snapshot_digest,
            total_evaluated=ranking.total_evaluated,
            released_count=ranking.released_count,
            ood_rejected_count=ranking.ood_rejected_count,
            fallback_station_count=ranking.fallback_station_count,
            late_telemetry_station_count=ranking.late_telemetry_station_count,
            degrade_reason_counts=degrade_counts,
            trip_sentinel_fields=trip.sentinel_fields,
            items=tuple(audit_items),
            trip_payload=payload_dict,
        )

    def _hydrate_receipt(self, conn: sqlite3.Connection, row: sqlite3.Row) -> ServeAuditReceipt:
        item_rows = conn.execute(
            "SELECT * FROM serve_rank_items WHERE receipt_id = ? ORDER BY rank ASC",
            (str(row["receipt_id"]),),
        ).fetchall()
        items = tuple(
            ServeRankAuditItem(
                rank=int(entry["rank"]),
                station_id=str(entry["station_id"]),
                station_name=str(entry["station_name"]),
                calibrated_confidence=float(entry["calibrated_confidence"]),
                expected_wait_minutes=float(entry["expected_wait_minutes"]),
                effective_power_kw=float(entry["effective_power_kw"]),
                release_allowed=bool(entry["release_allowed"]),
                ood_rejected=bool(entry["ood_rejected"]),
                ood_reasons=tuple(json.loads(str(entry["ood_reasons_json"]))),
                fallback_used=bool(entry["fallback_used"]),
                degrade_reason=str(entry["degrade_reason"]),
                prior_level=str(entry["prior_level"]),
                source_schema_version=str(entry["source_schema_version"]),
                config_hash=str(entry["config_hash"]),
                frame_digest=str(entry["frame_digest"]),
                late_frame_count=int(entry["late_frame_count"]),
            )
            for entry in item_rows
        )
        return ServeAuditReceipt(
            receipt_id=str(row["receipt_id"]),
            request_id=str(row["request_id"]),
            vehicle_id=str(row["vehicle_id"]),
            corridor_id=str(row["corridor_id"]),
            served_ts=int(row["served_ts"]),
            active_schema_version=str(row["active_schema_version"]),
            config_hash=str(row["config_hash"]),
            policy_version=str(row["policy_version"]),
            feature_snapshot_digest=str(row["feature_snapshot_digest"]),
            total_evaluated=int(row["total_evaluated"]),
            released_count=int(row["released_count"]),
            ood_rejected_count=int(row["ood_rejected_count"]),
            fallback_station_count=int(row["fallback_station_count"]),
            late_telemetry_station_count=int(row["late_telemetry_station_count"]),
            degrade_reason_counts=dict(json.loads(str(row["degrade_reason_counts_json"]))),
            trip_sentinel_fields=tuple(json.loads(str(row["trip_sentinel_fields_json"]))),
            items=items,
            trip_payload=dict(json.loads(str(row["trip_payload_json"]))),
        )

    def get_receipt(self, receipt_id: str) -> ServeAuditReceipt | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM serve_receipts WHERE receipt_id = ?",
                (receipt_id,),
            ).fetchone()
            if row is None:
                return None
            return self._hydrate_receipt(conn, row)

    def list_receipts(self, *, corridor_id: str | None = None, limit: int = 50) -> list[ServeAuditReceipt]:
        safe_limit = max(1, min(500, int(limit)))
        with self._connect() as conn:
            if corridor_id:
                rows = conn.execute(
                    "SELECT * FROM serve_receipts WHERE corridor_id = ? "
                    "ORDER BY served_ts DESC, receipt_id DESC LIMIT ?",
                    (corridor_id.upper(), safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM serve_receipts ORDER BY served_ts DESC, receipt_id DESC LIMIT ?",
                    (safe_limit,),
                ).fetchall()
            return [self._hydrate_receipt(conn, row) for row in rows]

    def summarize_health(self) -> AuditHealthSummary:
        with self._connect() as conn:
            receipt_count = int(conn.execute("SELECT COUNT(*) FROM serve_receipts").fetchone()[0])
            item_rows = conn.execute(
                "SELECT release_allowed, fallback_used, ood_rejected, late_frame_count, degrade_reason "
                "FROM serve_rank_items"
            ).fetchall()
            cfg_rows = conn.execute(
                "SELECT DISTINCT config_hash FROM serve_receipts ORDER BY config_hash ASC"
            ).fetchall()

        total_items = len(item_rows)
        released = sum(1 for row in item_rows if int(row["release_allowed"]) == 1)
        fallback = sum(1 for row in item_rows if int(row["fallback_used"]) == 1)
        ood_rej = sum(1 for row in item_rows if int(row["ood_rejected"]) == 1)
        late_cnt = sum(1 for row in item_rows if int(row["late_frame_count"]) > 0)
        reason_totals: dict[str, int] = {}
        for row in item_rows:
            code = str(row["degrade_reason"])
            reason_totals[code] = reason_totals.get(code, 0) + 1

        denom = float(max(1, total_items))
        return AuditHealthSummary(
            total_receipts=receipt_count,
            total_candidates_served=total_items,
            total_released_candidates=released,
            total_fallback_candidates=fallback,
            total_ood_rejected_candidates=ood_rej,
            total_late_telemetry_candidates=late_cnt,
            fallback_ratio=round(fallback / denom, 4),
            ood_rejection_ratio=round(ood_rej / denom, 4),
            degrade_reason_totals=reason_totals,
            distinct_config_hashes=tuple(str(row["config_hash"]) for row in cfg_rows),
        )

    def export_receipts_atomic_json(
        self,
        output_path: str | Path,
        *,
        corridor_id: str | None = None,
        limit: int = 200,
    ) -> AtomicExportManifest:
        """原子导出推荐服务回执与健康统计 JSON 快照。"""
        receipts = self.list_receipts(corridor_id=corridor_id, limit=limit)
        health = self.summarize_health()
        exported_ts = int(time.time())
        document = {
            "exported_ts": exported_ts,
            "corridor_filter": corridor_id.upper() if corridor_id else None,
            "health_summary": health.to_dict(),
            "receipts": [receipt.to_dict() for receipt in receipts],
        }
        digest, byte_size = write_json_atomic(output_path, document)
        return AtomicExportManifest(
            output_path=str(Path(output_path).resolve()),
            receipt_count=len(receipts),
            sha256=digest,
            byte_size=byte_size,
            exported_ts=exported_ts,
        )
