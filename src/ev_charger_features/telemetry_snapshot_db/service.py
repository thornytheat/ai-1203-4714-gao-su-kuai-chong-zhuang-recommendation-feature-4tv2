"""基于 SQLite WAL 的快充桩群遥测快照库与迟到水位线处理器。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import time
from typing import Callable, Iterable

from ev_charger_features.schema_version_bridge import CanonicalTelemetryFrame

from .contracts import (
    ArrivalStatus,
    StationProfile,
    StoredTelemetrySnapshot,
    TelemetryIngestReceipt,
    TelemetryRetractionReceipt,
    TelemetryRetractionRecord,
    WatermarkState,
)

# 已撤回快照的统一排除条件：实时特征、窗口序列与历史先验共用，杜绝错报遥测直接或间接回流。
_RETRACTION_FILTER = "snapshot_id NOT IN (SELECT snapshot_id FROM telemetry_retractions)"


class TelemetrySnapshotDB:
    """管理充电站台账、多版本遥测快照及乱序迟到窗水位线的 WAL 数据库。"""

    def __init__(self, db_path: str | Path, allowed_lateness_seconds: int = 900) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.allowed_lateness_seconds = max(0, int(allowed_lateness_seconds))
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
                CREATE TABLE IF NOT EXISTS station_catalog (
                    station_id TEXT PRIMARY KEY,
                    station_name TEXT NOT NULL,
                    corridor_id TEXT NOT NULL,
                    km_post REAL NOT NULL,
                    direction TEXT NOT NULL,
                    detour_km REAL NOT NULL,
                    total_connectors INTEGER NOT NULL,
                    rated_power_kw REAL NOT NULL,
                    voltage_v REAL NOT NULL,
                    operator_name TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS station_watermarks (
                    station_id TEXT PRIMARY KEY,
                    watermark_ts INTEGER NOT NULL,
                    on_time_count INTEGER NOT NULL DEFAULT 0,
                    late_accepted_count INTEGER NOT NULL DEFAULT 0,
                    late_expired_count INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS telemetry_snapshots (
                    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    station_id TEXT NOT NULL,
                    corridor_id TEXT NOT NULL,
                    event_ts INTEGER NOT NULL,
                    ingested_ts INTEGER NOT NULL,
                    source_schema_version TEXT NOT NULL,
                    target_schema_version TEXT NOT NULL,
                    available_connectors INTEGER,
                    total_connectors INTEGER,
                    queued_vehicles INTEGER,
                    rated_power_kw REAL,
                    live_power_kw REAL,
                    ambient_temp_c REAL,
                    voltage_v REAL NOT NULL,
                    fault_codes_json TEXT NOT NULL,
                    sentinel_missing_json TEXT NOT NULL,
                    migration_notes_json TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    frame_digest TEXT NOT NULL,
                    arrival_status TEXT NOT NULL,
                    lateness_seconds INTEGER NOT NULL,
                    watermark_at_ingest INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_telemetry_station_ts
                    ON telemetry_snapshots (station_id, event_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_telemetry_corridor_ts
                    ON telemetry_snapshots (corridor_id, event_ts DESC);

                CREATE TABLE IF NOT EXISTS telemetry_retractions (
                    retraction_id TEXT NOT NULL,
                    snapshot_id INTEGER NOT NULL UNIQUE,
                    station_id TEXT NOT NULL,
                    frame_digest TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    retracted_by TEXT NOT NULL,
                    retracted_ts INTEGER NOT NULL,
                    evidence_version INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_retractions_station
                    ON telemetry_retractions (station_id, retracted_ts DESC);

                CREATE TABLE IF NOT EXISTS evidence_version (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    version INTEGER NOT NULL
                );

                INSERT OR IGNORE INTO evidence_version (id, version) VALUES (1, 0);
                """
            )

    def journal_mode(self) -> str:
        with self._connect() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def upsert_station(self, profile: StationProfile) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO station_catalog (
                    station_id, station_name, corridor_id, km_post, direction,
                    detour_km, total_connectors, rated_power_kw, voltage_v, operator_name
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(station_id) DO UPDATE SET
                    station_name=excluded.station_name,
                    corridor_id=excluded.corridor_id,
                    km_post=excluded.km_post,
                    direction=excluded.direction,
                    detour_km=excluded.detour_km,
                    total_connectors=excluded.total_connectors,
                    rated_power_kw=excluded.rated_power_kw,
                    voltage_v=excluded.voltage_v,
                    operator_name=excluded.operator_name
                """,
                (
                    profile.station_id.upper(),
                    profile.station_name,
                    profile.corridor_id.upper(),
                    float(profile.km_post),
                    profile.direction.upper(),
                    float(profile.detour_km),
                    int(profile.total_connectors),
                    float(profile.rated_power_kw),
                    float(profile.voltage_v),
                    profile.operator_name,
                ),
            )

    def upsert_stations(self, profiles: Iterable[StationProfile]) -> int:
        count = 0
        for profile in profiles:
            self.upsert_station(profile)
            count += 1
        return count

    def list_stations(
        self,
        corridor_id: str | None = None,
        direction: str | None = None,
    ) -> list[StationProfile]:
        clauses: list[str] = []
        params: list[object] = []
        if corridor_id:
            clauses.append("corridor_id = ?")
            params.append(corridor_id.upper())
        if direction and direction.upper() != "BOTH":
            clauses.append("(direction = ? OR direction = 'BOTH')")
            params.append(direction.upper())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT * FROM station_catalog {where_sql} ORDER BY km_post ASC, station_id ASC"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [
            StationProfile(
                station_id=str(row["station_id"]),
                station_name=str(row["station_name"]),
                corridor_id=str(row["corridor_id"]),
                km_post=float(row["km_post"]),
                direction=str(row["direction"]),
                detour_km=float(row["detour_km"]),
                total_connectors=int(row["total_connectors"]),
                rated_power_kw=float(row["rated_power_kw"]),
                voltage_v=float(row["voltage_v"]),
                operator_name=str(row["operator_name"]),
            )
            for row in rows
        ]

    def ingest_frame(
        self,
        frame: CanonicalTelemetryFrame,
        *,
        ingested_ts: int | None = None,
    ) -> TelemetryIngestReceipt:
        """写入规范遥测帧并基于站点水位线显式标注准时、迟到窗内接受或超窗过期。"""
        now_ts = int(ingested_ts) if ingested_ts is not None else int(time.time())
        with self._connect() as conn:
            wm_row = conn.execute(
                "SELECT watermark_ts, on_time_count, late_accepted_count, late_expired_count "
                "FROM station_watermarks WHERE station_id = ?",
                (frame.station_id,),
            ).fetchone()

            if wm_row is None:
                current_wm = frame.event_ts
                arrival_status = ArrivalStatus.ON_TIME
                lateness_seconds = 0
                conn.execute(
                    "INSERT INTO station_watermarks (station_id, watermark_ts, on_time_count, late_accepted_count, late_expired_count) "
                    "VALUES (?, ?, 1, 0, 0)",
                    (frame.station_id, current_wm),
                )
            else:
                existing_wm = int(wm_row["watermark_ts"])
                if frame.event_ts >= existing_wm:
                    current_wm = frame.event_ts
                    arrival_status = ArrivalStatus.ON_TIME
                    lateness_seconds = 0
                    conn.execute(
                        "UPDATE station_watermarks SET watermark_ts = ?, on_time_count = on_time_count + 1 "
                        "WHERE station_id = ?",
                        (current_wm, frame.station_id),
                    )
                else:
                    current_wm = existing_wm
                    lateness_seconds = existing_wm - frame.event_ts
                    if lateness_seconds <= self.allowed_lateness_seconds:
                        arrival_status = ArrivalStatus.LATE_ACCEPTED
                        conn.execute(
                            "UPDATE station_watermarks SET late_accepted_count = late_accepted_count + 1 "
                            "WHERE station_id = ?",
                            (frame.station_id,),
                        )
                    else:
                        arrival_status = ArrivalStatus.LATE_EXPIRED
                        conn.execute(
                            "UPDATE station_watermarks SET late_expired_count = late_expired_count + 1 "
                            "WHERE station_id = ?",
                            (frame.station_id,),
                        )

            cursor = conn.execute(
                """
                INSERT INTO telemetry_snapshots (
                    station_id, corridor_id, event_ts, ingested_ts,
                    source_schema_version, target_schema_version,
                    available_connectors, total_connectors, queued_vehicles,
                    rated_power_kw, live_power_kw, ambient_temp_c, voltage_v,
                    fault_codes_json, sentinel_missing_json, migration_notes_json,
                    config_hash, frame_digest, arrival_status, lateness_seconds, watermark_at_ingest
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    frame.station_id,
                    frame.corridor_id,
                    int(frame.event_ts),
                    now_ts,
                    frame.source_schema_version,
                    frame.target_schema_version,
                    frame.available_connectors,
                    frame.total_connectors,
                    frame.queued_vehicles,
                    frame.rated_power_kw,
                    frame.live_power_kw,
                    frame.ambient_temp_c,
                    float(frame.voltage_v),
                    json.dumps(list(frame.fault_codes), ensure_ascii=False),
                    json.dumps(list(frame.sentinel_missing_fields), ensure_ascii=False),
                    json.dumps(list(frame.migration_notes), ensure_ascii=False),
                    frame.config_hash,
                    frame.frame_digest,
                    arrival_status.value,
                    int(lateness_seconds),
                    int(current_wm),
                ),
            )
            snapshot_id = int(cursor.lastrowid)

        return TelemetryIngestReceipt(
            snapshot_id=snapshot_id,
            station_id=frame.station_id,
            event_ts=frame.event_ts,
            arrival_status=arrival_status,
            lateness_seconds=lateness_seconds,
            watermark_ts=current_wm,
            included_in_window=arrival_status in {ArrivalStatus.ON_TIME, ArrivalStatus.LATE_ACCEPTED},
        )

    def _row_to_snapshot(self, row: sqlite3.Row) -> StoredTelemetrySnapshot:
        return StoredTelemetrySnapshot(
            snapshot_id=int(row["snapshot_id"]),
            station_id=str(row["station_id"]),
            corridor_id=str(row["corridor_id"]),
            event_ts=int(row["event_ts"]),
            ingested_ts=int(row["ingested_ts"]),
            source_schema_version=str(row["source_schema_version"]),
            target_schema_version=str(row["target_schema_version"]),
            available_connectors=None if row["available_connectors"] is None else int(row["available_connectors"]),
            total_connectors=None if row["total_connectors"] is None else int(row["total_connectors"]),
            queued_vehicles=None if row["queued_vehicles"] is None else int(row["queued_vehicles"]),
            rated_power_kw=None if row["rated_power_kw"] is None else float(row["rated_power_kw"]),
            live_power_kw=None if row["live_power_kw"] is None else float(row["live_power_kw"]),
            ambient_temp_c=None if row["ambient_temp_c"] is None else float(row["ambient_temp_c"]),
            voltage_v=float(row["voltage_v"]),
            fault_codes=tuple(json.loads(str(row["fault_codes_json"]))),
            sentinel_missing_fields=tuple(json.loads(str(row["sentinel_missing_json"]))),
            migration_notes=tuple(json.loads(str(row["migration_notes_json"]))),
            config_hash=str(row["config_hash"]),
            frame_digest=str(row["frame_digest"]),
            arrival_status=ArrivalStatus(str(row["arrival_status"])),
            lateness_seconds=int(row["lateness_seconds"]),
            watermark_at_ingest=int(row["watermark_at_ingest"]),
        )

    def get_watermark_state(self, station_id: str) -> WatermarkState | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM station_watermarks WHERE station_id = ?",
                (station_id.upper(),),
            ).fetchone()
        if row is None:
            return None
        return WatermarkState(
            station_id=str(row["station_id"]),
            watermark_ts=int(row["watermark_ts"]),
            allowed_lateness_seconds=self.allowed_lateness_seconds,
            on_time_count=int(row["on_time_count"]),
            late_accepted_count=int(row["late_accepted_count"]),
            late_expired_count=int(row["late_expired_count"]),
        )

    def get_latest_snapshot_at(
        self,
        station_id: str,
        as_of_ts: int,
        *,
        include_expired: bool = False,
    ) -> StoredTelemetrySnapshot | None:
        """获取截止 as_of_ts 时刻该站最新的一条有效遥测（含迟到窗内数据，已撤回帧除外）。"""
        status_clause = "" if include_expired else "AND arrival_status IN ('ON_TIME', 'LATE_ACCEPTED')"
        query = (
            f"SELECT * FROM telemetry_snapshots "
            f"WHERE station_id = ? AND event_ts <= ? AND {_RETRACTION_FILTER} {status_clause} "
            f"ORDER BY event_ts DESC, snapshot_id DESC LIMIT 1"
        )
        with self._connect() as conn:
            row = conn.execute(query, (station_id.upper(), int(as_of_ts))).fetchone()
        return None if row is None else self._row_to_snapshot(row)

    def query_window_snapshots(
        self,
        station_id: str,
        *,
        start_ts: int,
        end_ts: int,
        include_expired: bool = False,
        strict_before_end: bool = False,
    ) -> list[StoredTelemetrySnapshot]:
        """按事件时间窗查询遥测序列；迟到窗内被接纳的数据仍被计入并保留标记，已撤回帧一律剔除。"""
        upper_op = "<" if strict_before_end else "<="
        status_clause = "" if include_expired else "AND arrival_status IN ('ON_TIME', 'LATE_ACCEPTED')"
        query = (
            f"SELECT * FROM telemetry_snapshots "
            f"WHERE station_id = ? AND event_ts >= ? AND event_ts {upper_op} ? "
            f"AND {_RETRACTION_FILTER} {status_clause} "
            f"ORDER BY event_ts ASC, snapshot_id ASC"
        )
        with self._connect() as conn:
            rows = conn.execute(query, (station_id.upper(), int(start_ts), int(end_ts))).fetchall()
        return [self._row_to_snapshot(row) for row in rows]

    def query_historical_snapshots_before(
        self,
        *,
        as_of_ts: int,
        station_id: str | None = None,
        corridor_id: str | None = None,
    ) -> list[StoredTelemetrySnapshot]:
        """严格读取 event_ts < as_of_ts 的历史有效快照，阻断未来记录与已撤回错报参与先验计算。"""
        clauses = ["event_ts < ?", "arrival_status IN ('ON_TIME', 'LATE_ACCEPTED')", _RETRACTION_FILTER]
        params: list[object] = [int(as_of_ts)]
        if station_id:
            clauses.append("station_id = ?")
            params.append(station_id.upper())
        if corridor_id:
            clauses.append("corridor_id = ?")
            params.append(corridor_id.upper())
        query = (
            f"SELECT * FROM telemetry_snapshots WHERE {' AND '.join(clauses)} "
            f"ORDER BY event_ts ASC, snapshot_id ASC"
        )
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._row_to_snapshot(row) for row in rows]

    def count_snapshots(self) -> dict[str, int]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT arrival_status, COUNT(*) AS cnt FROM telemetry_snapshots GROUP BY arrival_status"
            ).fetchall()
            retracted = int(
                conn.execute("SELECT COUNT(*) FROM telemetry_retractions").fetchone()[0]
            )
        counts = {status.value: 0 for status in ArrivalStatus}
        for row in rows:
            counts[str(row["arrival_status"])] = int(row["cnt"])
        counts["total"] = sum(counts.values())
        counts["RETRACTED"] = retracted
        return counts

    def current_evidence_version(self) -> int:
        """读取当前遥测证据版本号：每生效一批撤回单调递增一次。"""
        with self._connect() as conn:
            row = conn.execute("SELECT version FROM evidence_version WHERE id = 1").fetchone()
        return int(row[0]) if row else 0

    def list_retractions(self) -> list[TelemetryRetractionRecord]:
        """按撤回时间正序回放全部错报遥测撤回留痕。"""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM telemetry_retractions ORDER BY retracted_ts ASC, snapshot_id ASC"
            ).fetchall()
        return [
            TelemetryRetractionRecord(
                retraction_id=str(row["retraction_id"]),
                snapshot_id=int(row["snapshot_id"]),
                station_id=str(row["station_id"]),
                frame_digest=str(row["frame_digest"]),
                reason=str(row["reason"]),
                retracted_by=str(row["retracted_by"]),
                retracted_ts=int(row["retracted_ts"]),
                evidence_version=int(row["evidence_version"]),
            )
            for row in rows
        ]

    def retract_snapshots(
        self,
        *,
        snapshot_ids: Iterable[int] | None = None,
        frame_digests: Iterable[str] | None = None,
        reason: str = "",
        retracted_by: str = "system",
        retracted_ts: int | None = None,
    ) -> TelemetryRetractionReceipt:
        """撤回一批错报遥测快照：追加撤回留痕并在有新撤回时推进证据版本号。

        同一快照重复撤回是幂等的（不重复计版本）；快照本体保持不可变，
        所有在线特征、窗口序列与历史先验查询统一通过撤回表过滤。
        """
        now_ts = int(retracted_ts) if retracted_ts is not None else int(time.time())
        requested_ids = {int(sid) for sid in (snapshot_ids or ())}
        requested_digests = {str(digest) for digest in (frame_digests or ())}
        if not requested_ids and not requested_digests:
            raise ValueError("retract_snapshots requires at least one snapshot_id or frame_digest")

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            matched_digests: set[str] = set()
            if requested_digests:
                placeholders = ",".join("?" for _ in requested_digests)
                digest_rows = conn.execute(
                    f"SELECT snapshot_id, frame_digest FROM telemetry_snapshots "
                    f"WHERE frame_digest IN ({placeholders})",
                    sorted(requested_digests),
                ).fetchall()
                for row in digest_rows:
                    requested_ids.add(int(row["snapshot_id"]))
                    matched_digests.add(str(row["frame_digest"]))

            found_rows: dict[int, sqlite3.Row] = {}
            if requested_ids:
                placeholders = ",".join("?" for _ in requested_ids)
                id_rows = conn.execute(
                    f"SELECT snapshot_id, station_id, frame_digest FROM telemetry_snapshots "
                    f"WHERE snapshot_id IN ({placeholders})",
                    sorted(requested_ids),
                ).fetchall()
                found_rows = {int(row["snapshot_id"]): row for row in id_rows}

            already_rows = conn.execute(
                "SELECT snapshot_id FROM telemetry_retractions"
            ).fetchall()
            already_set = {int(row["snapshot_id"]) for row in already_rows}

            not_found_ids = sorted(sid for sid in requested_ids if sid not in found_rows)
            new_ids = sorted(sid for sid in found_rows if sid not in already_set)
            already_ids = sorted(sid for sid in found_rows if sid in already_set)

            version_before = self._version_on_connection(conn)
            batch_seed = f"{sorted(new_ids)}:{now_ts}:{reason}:{retracted_by}"
            retraction_id = "ret_" + hashlib.sha256(batch_seed.encode("utf-8")).hexdigest()[:16]
            for sid in new_ids:
                row = found_rows[sid]
                conn.execute(
                    "INSERT INTO telemetry_retractions ("
                    "retraction_id, snapshot_id, station_id, frame_digest, reason, "
                    "retracted_by, retracted_ts, evidence_version"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        retraction_id,
                        sid,
                        str(row["station_id"]),
                        str(row["frame_digest"]),
                        str(reason),
                        str(retracted_by),
                        now_ts,
                        version_before + 1,
                    ),
                )
            if new_ids:
                conn.execute("UPDATE evidence_version SET version = version + 1 WHERE id = 1")
            evidence_version = self._version_on_connection(conn)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        return TelemetryRetractionReceipt(
            retraction_id=retraction_id,
            retracted_snapshot_ids=tuple(new_ids),
            already_retracted_snapshot_ids=tuple(already_ids),
            not_found_snapshot_ids=tuple(not_found_ids),
            unmatched_frame_digests=tuple(sorted(requested_digests - matched_digests)),
            evidence_version=evidence_version,
            retracted_ts=now_ts,
            reason=str(reason),
            retracted_by=str(retracted_by),
        )

    @staticmethod
    def _version_on_connection(conn: sqlite3.Connection) -> int:
        row = conn.execute("SELECT version FROM evidence_version WHERE id = 1").fetchone()
        return int(row[0]) if row else 0

    def commit_if_evidence_unchanged(
        self,
        expected_version: int,
        commit_fn: Callable[[], None],
    ) -> bool:
        """乐观并发守卫：仅当证据版本号未变时才执行并提交 commit_fn。

        复核等长耗时计算先读取版本号再基于该证据快照计算，提交前在同一
        写事务内复核版本号；若期间发生并发撤回（版本号已推进），计算结果
        基于旧证据，必须放弃生效，返回 False。
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if self._version_on_connection(conn) != int(expected_version):
                conn.rollback()
                return False
            commit_fn()
            conn.commit()
            return True
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
