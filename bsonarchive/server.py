"""HTTP front-end for the persistent .bson archive.

Run directly::

    python3 -m bsonarchive.server

or via Docker Compose (see ``docker-compose.yml``).  The service uses only
the Python standard library and one thread per connection; the storage
engine provides the concurrency guarantees (MVCC snapshots + pinning).
"""

from __future__ import annotations

import base64
import hashlib
import json
import mimetypes
import os
import re
import sys
import threading
import traceback
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from . import config
from .bson import (BSONError, SUPPORTED_TYPES, TYPE_NAMES,
                   validate_stream)
from .store import Store, StoreError, TicketConflict

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLES_DIR = REPO_ROOT / "samples"

TICKET_HEADERS = (
    "X-Request-Id",
    "X-Request-No",
    "X-Request-ID",
    "Request-Id",
    "Idempotency-Key",
    "X-Idempotency-Key",
    "X-Ticket",
)
TICKET_QUERY_KEYS = (
    "request_id", "request_no", "requestId", "ticket",
    "idempotency_key", "idempotency-key",
)

HTML_INDEX = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>BSON 1.1 持久卷归档 API</title>
<style>
body{{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;max-width:980px;margin:24px auto;padding:0 16px;color:#1f2937;line-height:1.55}}
h1{{font-size:22px}} h2{{font-size:17px;margin-top:28px;border-bottom:1px solid #e5e7eb;padding-bottom:4px}}
code,pre{{background:#f3f4f6;border-radius:4px}} code{{padding:1px 5px}}
pre{{padding:12px;overflow:auto;font-size:13px}}
table{{border-collapse:collapse;width:100%;font-size:13px}} td,th{{border:1px solid #d1d5db;padding:5px 8px;text-align:left;vertical-align:top}}
th{{background:#f9fafb}} .ok{{color:#047857}} .err{{color:#b91c1c}}
</style>
</head>
<body>
<h1>BSON 1.1 持久卷归档服务 <span style="font-size:13px;color:#6b7280">v{version}</span></h1>
<p>原始 BSON 字节归档：保留整数位宽（int32/int64）、二进制子类型、键序与原始字节；
写请求以单号幂等，导出锁定起始版并可与并发写/删/压实共存。</p>

<h2>快速验证</h2>
<pre># 健康与能力（含单文档长度/深度上限）
curl -s http://{host}:{port}/healthz
curl -s http://{host}:{port}/api/v1/info

# 上传嵌套样本（写请求带单号；同号同体重交返回原版本号）
curl -s -X POST http://{host}:{port}/api/v1/bson \\
  -H 'Content-Type: application/bson' -H 'X-Request-Id: demo-1' \\
  --data-binary @samples/nested_valid.bson | python3 -m json.tool

# 查版号 / 文档数 / 活字节 / 卷字节
curl -s http://{host}:{port}/api/v1/stats | python3 -m json.tool

# 流式导出（响应头 X-Export-Version 即锁定的起始版）
curl -s -D - -o /tmp/export.bson http://{host}:{port}/api/v1/export

# 按点路径删字段（禁止删顶层 _id；字节级保留其余类型/键序）
curl -s -X POST http://{host}:{port}/api/v1/delete \\
  -H 'Content-Type: application/json' -H 'X-Request-Id: del-1' \\
  -d '{{"operations":[{{"_id":"root-001","path":"meta.level1.level2.value"}}]}}'

# 压实并回收（同步完成后返回最新统计）
curl -s -X POST http://{host}:{port}/api/v1/compact | python3 -m json.tool

# 畸形样本（整批拒收，返回 reason + offset，原态不变）
for f in samples/malformed/*.bson; do
  echo "== $f"; curl -s -X POST http://{host}:{port}/api/v1/bson \\
    -H 'X-Request-Id: bad-$(basename $f)' --data-binary @"$f"; echo
done</pre>

<h2>主要端点（均提供 /api/v1 与无版本前缀别名）</h2>
<table>
<tr><th>方法</th><th>路径</th><th>说明</th></tr>
<tr><td>GET</td><td><code>/healthz</code></td><td>存活探针</td></tr>
<tr><td>GET</td><td><code>/api/v1/info</code></td><td>限制、允许类型、单号约定</td></tr>
<tr><td>GET</td><td><code>/api/v1/stats</code></td><td>version / documents / live_bytes / volume_bytes / 压实与钉选状态</td></tr>
<tr><td>POST</td><td><code>/api/v1/bson</code></td><td>原始 BSON 流整批上传；单号走 <code>X-Request-Id</code> 等头或 <code>?request_id=</code></td></tr>
<tr><td>GET</td><td><code>/api/v1/export[.bson]</code></td><td>流式导出当前（或 <code>?version=N</code>）锁定版本的全部文档原始字节</td></tr>
<tr><td>GET</td><td><code>/api/v1/documents</code></td><td>文档清单（_id 与字节数）</td></tr>
<tr><td>GET</td><td><code>/api/v1/documents/&lt;_id&gt;</code></td><td>取单篇原始 BSON</td></tr>
<tr><td>POST</td><td><code>/api/v1/delete</code></td><td>JSON 批量点路径删字段：<code>{{"operations":[{{"_id":"...","path":"a.b.c"}}]}}</code></td></tr>
<tr><td>DELETE</td><td><code>/api/v1/documents/&lt;_id&gt;/fields?path=a.b</code></td><td>单文档点路径删字段</td></tr>
<tr><td>POST</td><td><code>/api/v1/compact</code></td><td>触发压实+GC（默认同步等待；<code>?async=1</code> 后台）</td></tr>
<tr><td>GET</td><td><code>/api/v1/receipts/&lt;ticket&gt;</code></td><td>查单号回执（版本、载荷 SHA-256）</td></tr>
<tr><td>GET</td><td><code>/samples/&lt;name&gt;</code></td><td>读取仓库附带样本</td></tr>
</table>

<h2>错误响应</h2>
<p>所有拒收均为 <code>4xx/5xx</code> JSON：<code>{{"ok":false,"error":"&lt;code&gt;","reason":"...","offset":&lt;字节偏移&gt;}}</code>。
校验类错误整批拒收且不改变原状态；同单号不同载荷返回 <code>409 request_id_conflict</code> 并附 <code>original_version</code>。</p>

<h2>样本</h2>
<p>仓库 <code>samples/</code> 含 <code>nested_valid.bson</code>（嵌套 + 全部允许类型 + 位宽/二进制样例）
与 <code>samples/malformed/</code> 下各类畸形样本；<code>samples/MANIFEST.json</code> 记录每个样本期望的
错误码与偏移，可用 <code>python3 tools/make_samples.py</code> 重新生成。</p>
</body>
</html>"""


def _canonical_path(path: str) -> str:
    """Strip /api/v1 or /api prefix so handlers share one route table."""
    p = path.strip("/")
    for prefix in ("api/v1/", "api/"):
        if p.startswith(prefix):
            p = p[len(prefix):]
            break
    return "/" + p


class ArchiveHandler(BaseHTTPRequestHandler):
    store: Store  # injected by create_server

    server_version = "BSONArchive/1.1"
    protocol_version = "HTTP/1.1"

    # -- logging -----------------------------------------------------------

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        sys.stderr.write(
            f"[{self.log_date_time_string()}] {self.address_string()} "
            f"{fmt % args}\n"
        )

    # -- response helpers --------------------------------------------------

    def _send_json(self, status: int, obj: dict[str, Any],
                   extra_headers: dict[str, str] | None = None) -> None:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")
                          ).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type",
                             "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Bson-Archive", config.SERVICE_VERSION)
            self.send_header("Cache-Control", "no-store")
            for key, value in (extra_headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def _send_error(self, status: int, code: str, reason: str,
                    offset: int | None = None,
                    **extra: Any) -> None:
        obj: dict[str, Any] = {
            "ok": False, "error": code, "code": code, "reason": reason,
        }
        if offset is not None:
            obj["offset"] = offset
        obj.update(extra)
        self._send_json(status, obj)

    def _ticket(self, query: dict[str, list[str]],
                body_ticket: str | None = None) -> str | None:
        for header in TICKET_HEADERS:
            value = self.headers.get(header)
            if value and value.strip():
                return value.strip()[: config.MAX_TICKET_LEN]
        for key in TICKET_QUERY_KEYS:
            values = query.get(key)
            if values and values[0].strip():
                return values[0].strip()[: config.MAX_TICKET_LEN]
        if body_ticket and str(body_ticket).strip():
            return str(body_ticket).strip()[: config.MAX_TICKET_LEN]
        return None

    def _new_ticket(self) -> str:
        return f"srv-{uuid.uuid4().hex}"

    def _read_json_body(self) -> tuple[Any, bytes]:
        try:
            length = int(self.headers.get("Content-Length", "0") or "0")
        except ValueError:
            raise StoreError(400, "bad_request", "invalid Content-Length")
        if length > config.MAX_JSON_BYTES:
            raise StoreError(
                413, "json_too_large",
                f"JSON control body exceeds {config.MAX_JSON_BYTES} bytes",
                max_bytes=config.MAX_JSON_BYTES)
        raw = self.rfile.read(length) if length > 0 else b""
        if not raw:
            return None, raw
        try:
            return json.loads(raw.decode("utf-8")), raw
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise StoreError(400, "bad_json",
                              f"request body is not valid JSON: {exc}") from exc

    def _send_continue_if_expected(self) -> None:
        expect = (self.headers.get("Expect") or "").lower()
        if "100-continue" in expect:
            try:
                self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                self.wfile.flush()
            except OSError:
                pass

    def _stream_body_to_file(self, path: str) -> tuple[hashlib._Hash, int]:
        """Copy the request body to ``path`` in fixed chunks; hash it."""
        self._send_continue_if_expected()
        digest = hashlib.sha256()
        total = 0
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        with open(path, "wb") as out:
            if "chunked" in te:
                total = self._copy_chunked(out, digest)
            else:
                raw_len = self.headers.get("Content-Length")
                remaining = int(raw_len) if raw_len is not None else None
                while True:
                    if remaining is not None:
                        if remaining <= 0:
                            break
                        chunk = self.rfile.read(min(65536, remaining))
                        if not chunk:
                            break
                        remaining -= len(chunk)
                    else:
                        chunk = self.rfile.read(65536)
                        if not chunk:
                            break
                    out.write(chunk)
                    digest.update(chunk)
                    total += len(chunk)
            out.flush()
            os.fsync(out.fileno())
        return digest, total

    def _copy_chunked(self, out, digest) -> int:
        total = 0
        while True:
            size_line = self.rfile.readline(65536)
            if not size_line:
                break
            size_part = size_line.split(b";", 1)[0].strip()
            try:
                size = int(size_part, 16)
            except ValueError:
                raise StoreError(400, "bad_chunked_encoding",
                                 "invalid chunk size line")
            if size == 0:
                while True:
                    line = self.rfile.readline(65536)
                    if line in (b"\r\n", b"\n", b"", b"\r"):
                        break
                break
            remaining = size
            while remaining > 0:
                chunk = self.rfile.read(min(65536, remaining))
                if not chunk:
                    raise StoreError(400, "truncated_chunked_body",
                                     "connection ended inside a chunk")
                out.write(chunk)
                digest.update(chunk)
                total += len(chunk)
                remaining -= len(chunk)
            self.rfile.readline()  # chunk trailing CRLF
        return total

    # -- dispatch ----------------------------------------------------------

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def do_HEAD(self) -> None:  # noqa: N802
        self._dispatch("HEAD")

    def _dispatch(self, method: str) -> None:
        try:
            parsed = urlsplit(self.path)
            canonical = _canonical_path(parsed.path)
            query = parse_qs(parsed.query, keep_blank_values=True)
            self._route(method, canonical, query, parsed)
        except StoreError as exc:
            self._send_error(exc.status, exc.code, exc.reason, **exc.extra)
        except BSONError as exc:
            self._send_error(400, exc.code, exc.reason, exc.offset,
                             **exc.extra)
        except Exception as exc:  # keep the process (and thread) alive
            traceback.print_exc()
            self._send_error(500, "internal_error",
                             f"unexpected server error: {type(exc).__name__}: {exc}")

    def _route(self, method: str, path: str,
               query: dict[str, list[str]], parsed) -> None:
        store = self.store

        # ---- human index / probes / metadata ---------------------------
        if method == "GET" and path == "/":
            return self._h_index()
        if method in ("GET", "HEAD") and path in ("/healthz", "/health"):
            return self._send_json(200, {
                "ok": True, "status": "ok", "service": config.SERVICE_NAME,
                "version": config.SERVICE_VERSION,
                "bson": config.BSON_SPEC,
                "store_version": store.version,
            })
        if method == "GET" and path in ("/info", "/capabilities"):
            return self._h_info()
        if method == "GET" and path in ("/stats", "/state", "/metrics"):
            return self._send_json(200, store.stats())
        if method == "GET" and path == "/compact":
            stats = store.stats()
            return self._send_json(200, {"ok": True,
                                          "compaction": stats["compaction"]})

        # ---- export ------------------------------------------------------
        if method == "GET" and path in (
                "/export", "/export.bson", "/dump", "/dump.bson",
                "/download", "/download.bson", "/archive/export",
                "/backup/export", "/archive.bson"):
            return self._h_export(query)

        # ---- documents ---------------------------------------------------
        if method == "GET" and path == "/documents":
            return self._send_json(200, {
                "ok": True, "version": store.version,
                "count": len(store.list_documents()),
                "documents": store.list_documents(),
            })
        m = re.fullmatch(r"/documents/(?P<id>[^/]+)", path)
        if method == "GET" and m:
            return self._h_get_document(m.group("id"))
        m = re.fullmatch(r"/documents/(?P<id>[^/]+)/fields", path)
        if method == "DELETE" and m:
            return self._h_delete_field(m.group("id"), query)

        # ---- receipts / samples -----------------------------------------
        m = re.fullmatch(r"/receipts/(?P<ticket>[^/]+)", path)
        if method == "GET" and m:
            return self._h_receipt(m.group("ticket"))
        m = re.fullmatch(r"/samples/(?P<name>[A-Za-z0-9._-]+)", path)
        if method == "GET" and m:
            return self._h_sample(m.group("name"))

        # ---- writes ------------------------------------------------------
        if method in ("POST", "PUT") and path in (
                "/bson", "/bson/upload", "/upload", "/write", "/archives",
                "/archive", "/archive/upload", "/ingest", "/import",
                "/backup", "/backup/upload", "/streams",
                "/documents/batch"):
            return self._h_upload(query)
        if method == "POST" and path in (
                "/delete", "/fields/delete", "/delete-fields",
                "/fields", "/documents/delete-field",
                "/document/delete", "/delete-field"):
            return self._h_delete_batch(query)
        if method == "POST" and path == "/compact":
            return self._h_compact(query)

        self._send_error(404, "not_found",
                         f"no route for {method} {parsed.path}",
                         method=method, path=parsed.path)

    # -- handlers ----------------------------------------------------------

    def _h_index(self) -> None:
        host = config.HOST if config.HOST not in ("0.0.0.0", "") else "localhost"
        port = config.PORTS[0]
        html = HTML_INDEX.format(version=config.SERVICE_VERSION,
                                 host=host, port=port)
        body = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _h_info(self) -> None:
        self._send_json(200, {
            "ok": True,
            "service": config.SERVICE_NAME,
            "version": config.SERVICE_VERSION,
            "bson_spec": config.BSON_SPEC,
            "data_dir": config.DATA_DIR,
            "listen_ports": config.PORTS,
            "limits": {
                "max_doc_bytes": config.MAX_DOC_BYTES,
                "max_depth": config.MAX_DEPTH,
                "max_json_bytes": config.MAX_JSON_BYTES,
                "max_ticket_len": config.MAX_TICKET_LEN,
            },
            "allowed_types": [
                {"code": f"0x{t:02x}", "name": TYPE_NAMES[t]
                 if t in TYPE_NAMES else str(t)}
                for t in sorted(SUPPORTED_TYPES)
            ],
            "ticket": {
                "header_names": list(TICKET_HEADERS),
                "query_keys": list(TICKET_QUERY_KEYS),
                "semantics": "same ticket + identical request bytes returns "
                             "the original version; same ticket + different "
                             "bytes returns 409",
            },
            "endpoints": [
                "GET  /healthz",
                "GET  /api/v1/info",
                "GET  /api/v1/stats",
                "POST /api/v1/bson",
                "GET  /api/v1/export",
                "GET  /api/v1/documents",
                "GET  /api/v1/documents/{_id}",
                "POST /api/v1/delete",
                "DELETE /api/v1/documents/{_id}/fields?path=a.b",
                "POST /api/v1/compact",
                "GET  /api/v1/receipts/{ticket}",
                "GET  /samples/{name}",
            ],
        })

    def _reply_commit(self, manifest: dict[str, Any], outcome: str,
                      *, generated_ticket: bool, extra: dict[str, Any] | None = None) -> None:
        version, docs, live = self.store.quick_state()
        result = manifest.get("result") or {}
        obj: dict[str, Any] = {
            "ok": True,
            "request_id": manifest.get("request_id"),
            "version": manifest["version"],
            "current_version": version,
            "kind": manifest.get("kind"),
            "idempotent": outcome == "replay",
            "replayed": outcome == "replay",
            "ticket_generated": generated_ticket,
            "documents_total": docs,
            "live_bytes": live,
            "body_sha256": manifest.get("body_sha256"),
        }
        for key in ("documents_in_batch", "distinct_ids", "operations",
                    "documents_rewritten", "details"):
            if key in result:
                obj[key] = result[key]
        if extra:
            obj.update(extra)
        headers = {
            "X-Request-Id": str(manifest.get("request_id", "")),
            "X-Version": str(manifest["version"]),
            "X-Idempotent": "1" if outcome == "replay" else "0",
        }
        self._send_json(200, obj, headers)

    def _h_upload(self, query: dict[str, list[str]]) -> None:
        content_type = (self.headers.get("Content-Type") or "").lower()
        body_ticket = None
        envelope_b64 = None
        raw_json: bytes | None = None

        if "application/json" in content_type:
            payload, raw_json = self._read_json_body()
            if not isinstance(payload, dict):
                raise StoreError(400, "bad_envelope",
                                 "JSON upload envelope must be an object")
            body_ticket = payload.get("request_id") or payload.get("request_no")
            for key in ("bson_base64", "bson", "data_base64",
                        "documents_base64", "payload_base64", "bson_data"):
                if isinstance(payload.get(key), str):
                    envelope_b64 = payload[key]
                    break
            if envelope_b64 is None:
                raise StoreError(
                    400, "missing_bson_payload",
                    "JSON envelope requires one of bson_base64 / bson / "
                    "data_base64 fields containing base64 BSON stream")

        ticket = self._ticket(query, body_ticket)
        generated = ticket is None
        if generated:
            ticket = self._new_ticket()

        spool = self.store.tmp_path("req")
        try:
            if envelope_b64 is not None:
                try:
                    raw_bytes = base64.b64decode(envelope_b64,
                                                validate=False)
                except (ValueError, base64.binascii.Error) as exc:
                    raise StoreError(400, "bad_base64",
                                     f"base64 BSON payload is invalid: {exc}")
                digest = hashlib.sha256(raw_bytes)
                with open(spool, "wb") as out:
                    out.write(raw_bytes)
                    out.flush()
                    os.fsync(out.fileno())
            else:
                digest, _size = self._stream_body_to_file(spool)
            sha = digest.hexdigest()

            existing = self.store.get_receipt(ticket)
            if existing is not None:
                self.store._unlink_quiet(spool)
                if existing.get("body_sha256") == sha \
                        and existing.get("kind") == "write":
                    return self._reply_commit(
                        existing, "replay", generated_ticket=generated)
                raise TicketConflict(existing)

            docs = validate_stream(
                spool, max_doc_bytes=config.MAX_DOC_BYTES,
                max_depth=config.MAX_DEPTH)
            winners: dict[str, Any] = {}
            for rec in docs:  # same _id -> last occurrence wins
                winners[rec.id] = rec
            batch_result = {
                "documents_in_batch": len(docs),
                "distinct_ids": len(winners),
            }
            manifest, outcome = self.store.commit_write(
                ticket, sha, spool, winners, batch_result)
            if outcome == "created":
                return self._reply_commit(
                    manifest, "created", generated_ticket=generated)
            # On replay/conflict the commit did not consume the spool
            # (a concurrent request with the same ticket won the race).
            self.store._unlink_quiet(spool)
            if outcome == "replay":
                return self._reply_commit(
                    manifest, "replay", generated_ticket=generated)
            raise TicketConflict(manifest)
        except TicketConflict:
            self.store._unlink_quiet(spool)
            raise
        except BSONError:
            self.store._unlink_quiet(spool)
            raise
        except StoreError:
            self.store._unlink_quiet(spool)
            raise

    def _h_delete_batch(self, query: dict[str, list[str]]) -> None:
        payload, raw = self._read_json_body()
        if not isinstance(payload, dict):
            raise StoreError(400, "bad_request",
                             "delete request body must be a JSON object")
        body_ticket = payload.get("request_id") or payload.get("request_no")
        ticket = self._ticket(query, body_ticket)
        generated = ticket is None
        if generated:
            ticket = self._new_ticket()

        raw_ops = payload.get("operations")
        if raw_ops is None:
            raw_ops = payload.get("deletes") or payload.get("items")
        if not isinstance(raw_ops, list) or not raw_ops:
            raise StoreError(400, "bad_operations",
                             "request must contain a non-empty "
                             "'operations' list of {_id, path}")
        operations: list[dict[str, str]] = []
        for i, op in enumerate(raw_ops):
            if not isinstance(op, dict):
                raise StoreError(400, "bad_operation",
                                 f"operation {i} must be an object")
            doc_id = op.get("_id") or op.get("id")
            path = op.get("path") or op.get("dot_path")
            if not isinstance(doc_id, str) or not doc_id:
                raise StoreError(400, "bad_operation",
                                 f"operation {i} requires a non-empty "
                                 "string _id")
            if not isinstance(path, str) or not path:
                raise StoreError(400, "bad_operation",
                                 f"operation {i} requires a non-empty path")
            operations.append({"_id": doc_id, "path": path})

        sha = hashlib.sha256(raw or json.dumps(
            operations, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

        manifest, outcome = self.store.apply_delete(ticket, sha, operations)
        if outcome == "conflict":
            raise TicketConflict(manifest)
        self._reply_commit(manifest, outcome,
                           generated_ticket=generated)

    def _h_delete_field(self, doc_id: str,
                        query: dict[str, list[str]]) -> None:
        path = (query.get("path") or query.get("dot_path") or [None])[0]
        if path is None:
            # Allow a small JSON body {"path": "a.b"} on DELETE.
            try:
                payload, _raw = self._read_json_body()
            except StoreError:
                payload = None
            if isinstance(payload, dict):
                path = payload.get("path") or payload.get("dot_path")
        if not isinstance(path, str) or not path:
            raise StoreError(400, "missing_path",
                             "DELETE field requires ?path=a.b (dot path)")
        ticket = self._ticket(query)
        generated = ticket is None
        if generated:
            ticket = self._new_ticket()
        operations = [{"_id": doc_id, "path": path}]
        fingerprint = json.dumps(operations, sort_keys=True,
                                 separators=(",", ":")).encode("utf-8")
        sha = hashlib.sha256(fingerprint).hexdigest()
        manifest, outcome = self.store.apply_delete(ticket, sha, operations)
        if outcome == "conflict":
            raise TicketConflict(manifest)
        self._reply_commit(manifest, outcome, generated_ticket=generated)

    def _h_export(self, query: dict[str, list[str]]) -> None:
        target_raw = (query.get("version") or [None])[0]
        target: int | None = None
        if target_raw is not None and target_raw != "":
            try:
                target = int(target_raw)
            except ValueError:
                raise StoreError(400, "bad_version",
                                 f"version must be an integer, got "
                                 f"{target_raw!r}")
        snap = self.store.acquire_snapshot(target)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/bson")
            self.send_header("Content-Length", str(snap.total_bytes))
            self.send_header("X-Export-Version", str(snap.version))
            self.send_header("X-Archive-Version", config.SERVICE_VERSION)
            self.send_header("X-Document-Count", str(len(snap.items)))
            self.send_header(
                "Content-Disposition",
                f'attachment; filename="archive-v{snap.version}.bson"')
            self.end_headers()
            for _doc_id, loc in snap.items:
                self.store.stream_loc(loc, self.wfile.write)
            try:
                self.wfile.flush()
            except OSError:
                pass
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError, OSError):
            # Slow/closed client or a socket failure mid-stream.
            self.close_connection = True
        except Exception as exc:  # noqa: BLE001 - headers already sent
            sys.stderr.write(
                f"[bson-archive] export stream aborted at v{snap.version}: "
                f"{type(exc).__name__}: {exc}\n")
            self.close_connection = True
        finally:
            snap.close()

    def _h_get_document(self, doc_id: str) -> None:
        if doc_id in ("", ".", "..") or "/" in doc_id:
            raise StoreError(400, "bad_id", "invalid document _id")
        data, length = self.store.get_document(doc_id)
        if data is None:
            self._send_error(404, "document_not_found",
                             f"no document with _id {doc_id!r}", _id=doc_id)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/bson")
        self.send_header("Content-Length", str(length))
        self.send_header("X-Document-Id", doc_id)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _h_receipt(self, ticket: str) -> None:
        receipt = self.store.get_receipt(ticket)
        if receipt is None:
            self._send_error(404, "receipt_not_found",
                             f"no receipt for request id {ticket!r}",
                             request_id=ticket)
            return
        safe = {k: v for k, v in receipt.items()}
        self._send_json(200, {"ok": True, "receipt": safe})

    def _h_sample(self, name: str) -> None:
        path = (SAMPLES_DIR / name).resolve()
        try:
            path.relative_to(SAMPLES_DIR.resolve())
        except ValueError:
            raise StoreError(400, "bad_sample", "invalid sample name")
        if not path.is_file():
            self._send_error(404, "sample_not_found",
                             f"sample {name!r} not found", name=name)
            return
        data = path.read_bytes()
        ctype = mimetypes.guess_type(str(path))[0] or "application/octet-stream"
        if path.suffix == ".bson":
            ctype = "application/bson"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _h_compact(self, query: dict[str, list[str]]) -> None:
        async_mode = (query.get("async", [""])[0] in ("1", "true", "yes")
                      or query.get("wait", ["1"])[0] in ("0", "false", "no"))
        if async_mode:
            self.store.request_compaction()
            self._send_json(202, {
                "ok": True, "compaction": "scheduled",
                "stats": self.store.stats(),
            })
            return
        result = self.store.compact_and_gc()
        self._send_json(200, {
            "ok": True, "compacted": True,
            "compaction_result": result,
            "stats": self.store.stats(),
        })


def create_server(store: Store, host: str, port: int) -> ThreadingHTTPServer:
    handler = type("BoundArchiveHandler", (ArchiveHandler,), {"store": store})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd


def main() -> int:
    store = Store.open(
        config.DATA_DIR,
        max_doc_bytes=config.MAX_DOC_BYTES,
        max_depth=config.MAX_DEPTH,
        compact_every=config.COMPACT_EVERY,
    )
    store.start()

    httpds: list[ThreadingHTTPServer] = []
    for port in config.PORTS:
        try:
            httpd = create_server(store, config.HOST, port)
        except OSError as exc:
            print(f"[bson-archive] cannot bind {config.HOST}:{port}: {exc}",
                  file=sys.stderr, flush=True)
            continue
        thread = threading.Thread(
            target=httpd.serve_forever, name=f"http-{port}", daemon=True)
        thread.start()
        httpds.append(httpd)
        print(f"[bson-archive] {config.SERVICE_NAME} {config.SERVICE_VERSION} "
              f"listening on http://{config.HOST}:{port} "
              f"(data_dir={config.DATA_DIR}, max_doc_bytes="
              f"{config.MAX_DOC_BYTES}, max_depth={config.MAX_DEPTH}, "
              f"recovered_version={store.version}, documents="
              f"{len(store.idx)})", flush=True)

    if not httpds:
        store.stop()
        return 1

    stop_event = threading.Event()

    def _handle_signal(_signum, _frame) -> None:  # noqa: ANN001
        stop_event.set()

    try:
        import signal
        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)
    except (ValueError, OSError):
        pass

    try:
        while not stop_event.wait(timeout=0.5):
            pass
    finally:
        for httpd in httpds:
            httpd.shutdown()
            httpd.server_close()
        store.stop()
        print("[bson-archive] stopped", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
