# 数据契约、配置规范与 HTTP/CLI 接口说明

## 1. 核心数据契约

### 1.1 高速补能请求 (`TripContext`)

| 字段 | 类型 | 必填 | 校验与哨兵规则 |
|---|---|---|---|
| `request_id` | string | 是 | 非空且非哨兵，否则隔离 |
| `vehicle_id` | string | 是 | 非空且非哨兵，否则隔离 |
| `corridor_id` | string | 是 | 自动转大写（如 `G2`、`G15`） |
| `current_km_post` | float | 是 | 区间 `[0.0, 5000.0]` |
| `direction` | enum | 否 | `UPBOUND` / `DOWNBOUND` / `BOTH`，默认 `UPBOUND` |
| `query_ts` | int/ISO | 是 | 自动兼容秒、毫秒整数与 ISO-8601 字符串 |
| `soc_pct` | float | 否 | `[0.0, 100.0]`；空值哨兵标为 `MISSING`，越界标为 `INVALID` 并隔离 |
| `target_soc_pct` | float | 否 | `[10.0, 100.0]`；缺省或哨兵时按默认 `80.0` 估算需电量 |
| `battery_kwh` | float | 否 | `[20.0, 200.0]`；缺省或哨兵时按 `75.0` 估算 |
| `vehicle_voltage_v` | float | 否 | `[250.0, 1200.0]`；用于与 400V/800V 桩群匹配 |
| `preferred_power_kw` | float | 否 | `[30.0, 800.0]` |
| `max_detour_km` | float | 否 | `[0.0, 80.0]` |
| `ambient_temp_c` | float | 否 | `[-50.0, 70.0]` |
| `is_holiday_peak` | bool | 否 | 节假日高峰标记，影响先验排队倍率与等待桶先验 |

### 1.2 规范遥测帧 (`CanonicalTelemetryFrame`)

所有 v1 / v2 / v3 桩群遥测帧经 `SchemaVersionBridge.bridge()` 桥接为统一字段：

- `station_id`, `corridor_id`, `event_ts`（UNIX 秒）
- `available_connectors`, `total_connectors`, `queued_vehicles`（可空整数，空值哨兵保留 `None`）
- `rated_power_kw`, `live_power_kw`, `ambient_temp_c`, `voltage_v`（可空/默认浮点）
- `fault_codes`（去重后的大写故障码元组）
- 血缘字段：`source_schema_version`, `target_schema_version`, `config_hash`, `frame_digest`, `migration_notes`, `sentinel_missing_fields`

### 1.3 降级原因码与先验层级

- `DegradeReasonCode`：`LIVE_OK`、`LIVE_WITH_LATE_FRAME`、`TELEMETRY_MISSING`、`TELEMETRY_STALE`、`TELEMETRY_PARTIAL_SENTINEL`
- `PriorLevel`：`NONE`、`STATION_HOUR_PRIOR`、`CORRIDOR_HOUR_PRIOR`、`STATION_ALL_HOUR_PRIOR`、`GLOBAL_CONSERVATIVE_PRIOR`
- `ArrivalStatus`：`ON_TIME`、`LATE_ACCEPTED`（迟到秒数 `<= allowed_lateness_seconds`）、`LATE_EXPIRED`（超窗隔离）

## 2. 配置文件说明

- `configs/schema_registry.json`：定义 `code_version`、`active_schema_version`、`allowed_lateness_seconds`、`telemetry_stale_ttl_seconds`、`null_sentinels`、`schema_versions`（v1/v2/v3 字段别名表与功率缩放系数）及 `feature_graph_edges`（DAG 依赖边）。
- `configs/ranking_policy.json`：定义排队时长桶中心点、功率档位、温度缩放参数 `calibration_temperature`、OOD 均值/标准差与物理边界门限、精排权重和最小放行置信度 `min_release_confidence`。

## 3. SQLite WAL 表结构

- `telemetry_snapshots.sqlite3`（WAL 模式）：
  - `station_catalog`：快充站静态台账（桩号、走廊、里程桩、方向、绕行距离、枪数、额定功率、电压）
  - `station_watermarks`：每站事件时间水位线与 `ON_TIME / LATE_ACCEPTED / LATE_EXPIRED` 计数
  - `telemetry_snapshots`：规范遥测快照、迟到状态与特征摘要
- `serve_audit.sqlite3`（WAL 模式）：
  - `serve_receipts`：服务回执头信息（`receipt_id`, `active_schema_version`, `config_hash`, `feature_snapshot_digest`, 降级分布）
  - `serve_rank_items`：每条候选站的校准置信度、OOD 拒识原因、降级码与来源 Schema 版本

## 4. HTTP API 契约

- `GET /healthz` -> `200 OK`：返回状态、当前 Schema 版本、配置哈希、拓扑序、WAL 模式与计数摘要。
- `GET /routes` -> `200 OK`：返回所有已注册端点清单。
- `GET /api/v1/stations?corridor_id=G2` -> `200 OK`：返回站点台账列表。
- `POST /api/v1/telemetry/ingest` -> `200 OK`：入参 `{"frames": [...], "upstream_digest": "..."}`，返回入库、迟到、拒绝计数与回执明细。
- `POST /api/v1/recommend` -> `200 OK`（放行）或 `422 Unprocessable Entity`（脏请求隔离）：返回排序结果与审计回执。
- `GET /api/v1/audit/receipts?receipt_id=...` 或 `?corridor_id=G2&limit=20` -> `200 OK`。
- `GET /api/v1/audit/health` -> `200 OK`：返回全局降级比例、OOD 拒识比例与历史配置哈希清单。
- `POST /api/v1/audit/export` -> `200 OK`：原子写出 JSON 快照至数据目录并返回文件路径、条目数与 `sha256`。

## 5. 命令行接口（CLI）

- `python3 -m ev_charger_features bootstrap [--include-dirty]`
- `python3 -m ev_charger_features ingest --input <jsonl>`
- `python3 -m ev_charger_features recommend --query-file <json> [--top-k 5]`
- `python3 -m ev_charger_features demo --mode normal|dirty [--export-json <path>]`
- `python3 -m ev_charger_features audit-export --output <path> [--corridor-id G2]`
- `python3 -m ev_charger_features serve --host 0.0.0.0 --port 8000 [--bootstrap-sample]`
