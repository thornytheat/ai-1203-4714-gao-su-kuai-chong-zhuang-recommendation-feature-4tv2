"""从 sample_data 目录加载高速站点台账与多版本遥测样本的引导器。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .pipeline import ChargerRecommendationPipeline


def read_jsonl_records(file_path: str | Path) -> list[dict[str, Any]]:
    """逐行读取 JSONL 遥测流文件，自动忽略空行。"""
    path_obj = Path(file_path)
    records: list[dict[str, Any]] = []
    with path_obj.open("r", encoding="utf-8") as handle:
        for raw_line in handle:
            stripped = raw_line.strip()
            if not stripped:
                continue
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                records.append(parsed)
    return records


def read_json_document(file_path: str | Path) -> Any:
    path_obj = Path(file_path)
    with path_obj.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def bootstrap_sample_workspace(
    pipeline: ChargerRecommendationPipeline,
    *,
    include_dirty: bool = False,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    """向指定流水线灌入城际快充站台账、历史基线遥测及可选脏数据流。"""
    base_dir = Path(sample_dir) if sample_dir is not None else pipeline.settings.sample_data_dir
    stations_doc = read_json_document(base_dir / "corridor_stations.json")
    station_list = stations_doc.get("stations", [])
    historical_frames = stations_doc.get("historical_baseline_frames", [])

    registered = pipeline.register_stations(station_list)
    baseline_summary = pipeline.ingest_telemetry_batch(
        historical_frames,
        upstream_digest="historical_baseline_seed",
    )

    normal_frames = read_jsonl_records(base_dir / "telemetry_v1_v2_normal.jsonl")
    normal_summary = pipeline.ingest_telemetry_batch(
        normal_frames,
        upstream_digest="normal_live_stream",
    )

    dirty_summary: dict[str, Any] | None = None
    if include_dirty:
        dirty_frames = read_jsonl_records(base_dir / "telemetry_dirty_edge_cases.jsonl")
        dirty_summary = pipeline.ingest_telemetry_batch(
            dirty_frames,
            upstream_digest="dirty_edge_stream",
        )

    return {
        "registered_stations": registered,
        "baseline_ingested": baseline_summary["ingested_count"],
        "normal_ingested": normal_summary["ingested_count"],
        "normal_late_accepted": normal_summary["late_accepted_count"],
        "dirty_ingested": dirty_summary["ingested_count"] if dirty_summary else 0,
        "dirty_rejected": dirty_summary["rejected_count"] if dirty_summary else 0,
        "dirty_late_accepted": dirty_summary["late_accepted_count"] if dirty_summary else 0,
        "dirty_late_expired": dirty_summary["late_expired_count"] if dirty_summary else 0,
    }
