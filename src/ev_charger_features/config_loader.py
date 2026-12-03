"""加载特征 Schema 注册表、排序策略配置与运行环境变量。"""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import Any


def discover_project_root() -> Path:
    """定位包含 configs/ 目录的工程根目录。"""
    candidate = Path(__file__).resolve().parent.parent.parent
    if (candidate / "configs").is_dir():
        return candidate
    cwd = Path.cwd().resolve()
    if (cwd / "configs").is_dir():
        return cwd
    return candidate


@dataclass(frozen=True)
class RuntimeSettings:
    """运行期路径、超时门限与 JSON 策略集合。"""

    project_root: Path
    config_dir: Path
    data_dir: Path
    sample_data_dir: Path
    telemetry_db_path: Path
    audit_db_path: Path
    allowed_lateness_seconds: int
    telemetry_stale_ttl_seconds: int
    schema_registry: dict[str, Any]
    ranking_policy: dict[str, Any]

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "config_dir": str(self.config_dir),
            "data_dir": str(self.data_dir),
            "telemetry_db_path": str(self.telemetry_db_path),
            "audit_db_path": str(self.audit_db_path),
            "allowed_lateness_seconds": self.allowed_lateness_seconds,
            "telemetry_stale_ttl_seconds": self.telemetry_stale_ttl_seconds,
            "active_schema_version": self.schema_registry.get("active_schema_version"),
            "policy_version": self.ranking_policy.get("policy_version"),
        }


def _load_json_file(file_path: Path) -> dict[str, Any]:
    if not file_path.is_file():
        raise FileNotFoundError(f"Required config file not found: {file_path}")
    with file_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Config file must contain a JSON object: {file_path}")
    return data


def load_runtime_settings(
    *,
    config_dir: str | Path | None = None,
    data_dir: str | Path | None = None,
    sample_data_dir: str | Path | None = None,
) -> RuntimeSettings:
    """装配运行配置，允许命令行参数与环境变量逐层覆盖。"""
    project_root = discover_project_root()
    resolved_cfg_dir = Path(
        config_dir or os.environ.get("EV_CHARGER_CONFIG_DIR") or (project_root / "configs")
    ).resolve()
    resolved_data_dir = Path(
        data_dir or os.environ.get("EV_CHARGER_DATA_DIR") or (project_root / "data")
    ).resolve()
    resolved_sample_dir = Path(sample_data_dir or (project_root / "sample_data")).resolve()
    resolved_data_dir.mkdir(parents=True, exist_ok=True)

    schema_registry = _load_json_file(resolved_cfg_dir / "schema_registry.json")
    ranking_policy = _load_json_file(resolved_cfg_dir / "ranking_policy.json")

    env_lateness = os.environ.get("EV_CHARGER_ALLOWED_LATENESS_S")
    allowed_lateness = (
        int(env_lateness)
        if env_lateness and env_lateness.isdigit()
        else int(schema_registry.get("allowed_lateness_seconds", 900))
    )
    env_stale_ttl = os.environ.get("EV_CHARGER_STALE_TTL_S")
    stale_ttl = (
        int(env_stale_ttl)
        if env_stale_ttl and env_stale_ttl.isdigit()
        else int(schema_registry.get("telemetry_stale_ttl_seconds", 600))
    )

    return RuntimeSettings(
        project_root=project_root,
        config_dir=resolved_cfg_dir,
        data_dir=resolved_data_dir,
        sample_data_dir=resolved_sample_dir,
        telemetry_db_path=resolved_data_dir / "telemetry_snapshots.sqlite3",
        audit_db_path=resolved_data_dir / "serve_audit.sqlite3",
        allowed_lateness_seconds=allowed_lateness,
        telemetry_stale_ttl_seconds=stale_ttl,
        schema_registry=schema_registry,
        ranking_policy=ranking_policy,
    )
