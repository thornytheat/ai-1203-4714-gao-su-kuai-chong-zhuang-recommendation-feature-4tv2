"""基于 Python 3.11 标准库 ThreadingHTTPServer 的高速快充推荐 HTTP 服务。"""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from .pipeline import ChargerRecommendationPipeline

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "服务存活检查、SQLite WAL 状态与特征版本摘要"},
    {"method": "GET", "path": "/routes", "summary": "返回所有已注册的 HTTP 业务路由清单"},
    {"method": "GET", "path": "/api/v1/stations", "summary": "按高速走廊查询已登记快充站台账"},
    {"method": "POST", "path": "/api/v1/telemetry/ingest", "summary": "批量写入多版本充电桩遥测并标注水位线迟到窗"},
    {"method": "POST", "path": "/api/v1/recommend", "summary": "执行特征兼容、断流回退、排队预估与校准精排推荐"},
    {"method": "GET", "path": "/api/v1/audit/receipts", "summary": "按走廊或回执编号查询历史推荐审计回执"},
    {"method": "GET", "path": "/api/v1/audit/health", "summary": "聚合查询线上遥测降级比例与 OOD 拒识健康看板"},
    {"method": "POST", "path": "/api/v1/audit/export", "summary": "原子导出服务回执 JSON 快照并返回 SHA-256 校验码"},
)


class ChargerFeatureHTTPServer(ThreadingHTTPServer):
    """持有推荐流水线实例的多线程标准库 HTTP 服务器。"""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: ChargerRecommendationPipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, ChargerFeatureRequestHandler)


class ChargerFeatureRequestHandler(BaseHTTPRequestHandler):
    """处理健康检查、遥测写入、快充站推荐与审计导出请求的 HTTP 处理器。"""

    server: ChargerFeatureHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, payload: Any) -> None:
        body = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> Any:
        length_header = self.headers.get("Content-Length", "0").strip()
        if not length_header.isdigit():
            raise ValueError("Invalid Content-Length header")
        body_len = int(length_header)
        if body_len <= 0:
            return {}
        if body_len > 4 * 1024 * 1024:
            raise ValueError("Request body exceeds 4 MiB limit")
        raw_bytes = self.rfile.read(body_len)
        return json.loads(raw_bytes.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route_path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        pipeline = self.server.pipeline

        if route_path == "/healthz":
            self._send_json(HTTPStatus.OK, pipeline.health_status())
            return

        if route_path == "/routes":
            self._send_json(
                HTTPStatus.OK,
                {
                    "service": "ev_charger_features",
                    "route_count": len(ROUTE_CATALOG),
                    "routes": list(ROUTE_CATALOG),
                },
            )
            return

        if route_path == "/api/v1/stations":
            corridor = query.get("corridor_id", [None])[0]
            stations = pipeline.list_stations(corridor_id=corridor)
            self._send_json(
                HTTPStatus.OK,
                {"count": len(stations), "stations": stations},
            )
            return

        if route_path == "/api/v1/audit/health":
            self._send_json(HTTPStatus.OK, pipeline.audit_health().to_dict())
            return

        if route_path == "/api/v1/audit/receipts":
            receipt_id = query.get("receipt_id", [None])[0]
            if receipt_id:
                found = pipeline.audit_store.get_receipt(receipt_id)
                if found is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Receipt not found: {receipt_id}"})
                    return
                self._send_json(HTTPStatus.OK, found.to_dict())
                return
            corridor = query.get("corridor_id", [None])[0]
            limit_raw = query.get("limit", ["20"])[0]
            limit_val = int(limit_raw) if limit_raw.isdigit() else 20
            receipts = pipeline.audit_store.list_receipts(corridor_id=corridor, limit=limit_val)
            self._send_json(
                HTTPStatus.OK,
                {"count": len(receipts), "receipts": [item.to_dict() for item in receipts]},
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {route_path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route_path = parsed.path.rstrip("/") or "/"
        pipeline = self.server.pipeline

        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Malformed JSON payload: {exc}"})
            return

        if route_path == "/api/v1/telemetry/ingest":
            records = body.get("frames", []) if isinstance(body, dict) else body
            if not isinstance(records, list):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Expected list of telemetry frames"})
                return
            upstream = str(body.get("upstream_digest", "http_ingest")) if isinstance(body, dict) else "http_ingest"
            result = pipeline.ingest_telemetry_batch(records, upstream_digest=upstream)
            self._send_json(HTTPStatus.OK, result)
            return

        if route_path == "/api/v1/recommend":
            if not isinstance(body, dict):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Expected JSON object for trip context"})
                return
            top_k_raw = body.get("top_k")
            top_k_val = int(top_k_raw) if isinstance(top_k_raw, int) and top_k_raw > 0 else None
            outcome = pipeline.recommend(body, top_k=top_k_val, persist_audit=True)
            status = HTTPStatus.OK if outcome.accepted else HTTPStatus.UNPROCESSABLE_ENTITY
            self._send_json(status, outcome.to_dict())
            return

        if route_path == "/api/v1/audit/export":
            if not isinstance(body, dict):
                body = {}
            filename = str(body.get("filename", "audit_export_snapshot.json")).strip()
            safe_name = Path(filename).name or "audit_export_snapshot.json"
            output_path = pipeline.settings.data_dir / safe_name
            corridor = body.get("corridor_id")
            limit_val = int(body.get("limit", 100)) if str(body.get("limit", "100")).isdigit() else 100
            manifest = pipeline.export_audit_snapshot(output_path, corridor_id=corridor, limit=limit_val)
            self._send_json(HTTPStatus.OK, manifest.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {route_path}"})


def create_http_server(
    pipeline: ChargerRecommendationPipeline,
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> ChargerFeatureHTTPServer:
    """构造并绑定多线程 HTTP 服务实例（便于命令行启动及单元测试）。"""
    return ChargerFeatureHTTPServer((host, int(port)), pipeline)
