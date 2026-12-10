#!/usr/bin/env python3
"""End-to-end self-test for the persistent .bson archive HTTP API.

Run from the repository root::

    python3 -I tools/selftest.py

The suite uses only the Python standard library.  It starts in-process
servers for functional / concurrency checks and real subprocess servers
for SIGKILL-restart durability and memory-boundedness checks.  Exit code
is non-zero if any assertion fails.
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

os.environ.setdefault("MAINT_INTERVAL_SECONDS", "0.5")

from bsonarchive.bson import (  # noqa: E402
    Binary, Int32, Int64, BSONError, decode_document, encode_document,
    validate_stream,
)
from bsonarchive import config  # noqa: E402
from bsonarchive.server import create_server  # noqa: E402
from bsonarchive.store import Store  # noqa: E402

SAMPLES = REPO_ROOT / "samples"
MALFORMED = sorted((SAMPLES / "malformed").glob("*.bson"))

FAILURES: list[str] = []
CHECKS = 0
SECTION = ""


def section(name: str) -> None:
    global SECTION
    SECTION = name
    print(f"\n=== {name} ===", flush=True)


def check(cond: bool, label: str, detail: Any = None) -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {label}")
    else:
        msg = f"FAIL  [{SECTION}] {label}"
        if detail is not None:
            msg += f" :: {detail!r}"
        print(msg, flush=True)
        FAILURES.append(msg)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, port: int, host: str = "127.0.0.1",
                 timeout: float = 60.0) -> None:
        self.port = port
        self.host = host
        self.timeout = timeout

    def raw(self, method: str, path: str, body: bytes | None = None,
            headers: dict[str, str] | None = None,
            timeout: float | None = None) -> tuple[int, dict[str, str], bytes]:
        conn = http.client.HTTPConnection(
            self.host, self.port, timeout=timeout or self.timeout)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            data = resp.read()
            hdrs = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, data, hdrs
        finally:
            conn.close()

    def json_call(self, method: str, path: str, obj: Any = None,
                   headers: dict[str, str] | None = None,
                   raw_body: bytes | None = None) -> tuple[int, dict, dict[str, str]]:
        h = dict(headers or {})
        body = raw_body
        if obj is not None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            h.setdefault("Content-Type", "application/json")
        status, data, hdrs = self.raw(method, path, body, h)
        try:
            parsed = json.loads(data.decode("utf-8")) if data else {}
        except Exception:
            parsed = {"_raw": data[:300].decode("utf-8", "replace")}
        return status, parsed, hdrs

    def upload_bson(self, data: bytes, ticket: str | None = None,
                    path: str = "/api/v1/bson",
                    extra_headers: dict[str, str] | None = None
                    ) -> tuple[int, dict, dict[str, str]]:
        h = {"Content-Type": "application/bson"}
        if ticket is not None:
            h["X-Request-Id"] = ticket
        if extra_headers:
            h.update(extra_headers)
        return self.json_call("POST", path, raw_body=data, headers=h)

    def stats(self) -> dict:
        status, obj, _ = self.json_call("GET", "/api/v1/stats")
        assert status == 200, (status, obj)
        return obj

    def export(self, version: int | None = None) -> tuple[int, bytes, dict[str, str]]:
        path = "/api/v1/export" + (f"?version={version}" if version is not None else "")
        status, data, hdrs = self.raw("GET", path)
        return status, data, hdrs

    def wait_health(self, timeout: float = 30.0, proc: subprocess.Popen | None = None) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"subprocess exited early: {proc.returncode}")
            try:
                with urllib.request.urlopen(
                        f"http://{self.host}:{self.port}/healthz", timeout=2) as r:
                    if r.status == 200:
                        return
            except Exception as exc:  # noqa: BLE001
                last = exc
                time.sleep(0.1)
        raise TimeoutError(f"health check failed: {last}")


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_inproc(data_dir: str, compact_every: int = 8,
                 start_maint: bool = True):
    store = Store.open(data_dir, max_doc_bytes=config.MAX_DOC_BYTES,
                       max_depth=config.MAX_DEPTH, compact_every=compact_every)
    if start_maint:
        store.start()
    httpd = create_server(store, "127.0.0.1", 0)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return store, httpd, Client(httpd.server_address[1])


def stop_inproc(store: Store, httpd) -> None:
    httpd.shutdown()
    httpd.server_close()
    store.stop()


def start_subproc(data_dir: Path, port: int) -> tuple[subprocess.Popen, Any]:
    data_dir.mkdir(parents=True, exist_ok=True)
    log = open(data_dir / "server.log", "wb")
    env = dict(os.environ)
    env.update({
        "DATA_DIR": str(data_dir),
        "LISTEN_PORTS": str(port),
        "HOST": "127.0.0.1",
        "MAINT_INTERVAL_SECONDS": "0.5",
        "PYTHONPATH": str(REPO_ROOT),
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "bsonarchive.server"],
        cwd=str(REPO_ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    client = Client(port)
    client.wait_health(proc=proc)
    return proc, log


def kill_hard(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=10)


def read_rss(proc: subprocess.Popen) -> int:
    try:
        text = Path(f"/proc/{proc.pid}/status").read_text()
        for line in text.splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except Exception:  # noqa: BLE001
        return -1
    return -1


class SlowExport(threading.Thread):
    """Drain an export slowly with fixed-size reads to hold the pin open."""

    def __init__(self, port: int, path: str = "/api/v1/export",
                 chunk: int = 65536, delay: float = 0.012):
        super().__init__(daemon=True)
        self.port = port
        self.path = path
        self.chunk = chunk
        self.delay = delay
        self.body = bytearray()
        self.headers: dict[str, str] = {}
        self.export_version: int | None = None
        self.error: Exception | None = None
        self.started = threading.Event()

    def run(self) -> None:
        try:
            sock = socket.create_connection(("127.0.0.1", self.port), timeout=60)
            req = (f"GET {self.path} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                   "Connection: close\r\n\r\n").encode()
            sock.sendall(req)
            buf = b""
            while b"\r\n\r\n" not in buf:
                part = sock.recv(4096)
                if not part:
                    break
                buf += part
            head, _, rest = buf.partition(b"\r\n\r\n")
            lines = head.decode("iso-8859-1").split("\r\n")
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    self.headers[k.strip().lower()] = v.strip()
            self.export_version = int(self.headers.get("x-export-version", "0"))
            self.body.extend(rest)
            self.started.set()
            while True:
                part = sock.recv(self.chunk)
                if not part:
                    break
                self.body.extend(part)
                time.sleep(self.delay)
            sock.close()
        except Exception as exc:  # noqa: BLE001
            self.error = exc
            self.started.set()


# ---------------------------------------------------------------------------
# Test phases
# ---------------------------------------------------------------------------

def phase_functional(tmp: Path) -> None:
    section("1. functional API: upload, ticket idempotency, conflicts")
    data_dir = tmp / "store-func"
    store, httpd, cli = start_inproc(str(data_dir))
    try:
        status, health, _ = cli.json_call("GET", "/healthz")
        check(status == 200 and health.get("status") == "ok", "healthz 200")

        status, info, _ = cli.json_call("GET", "/api/v1/info")
        check(status == 200 and info["limits"]["max_doc_bytes"] == config.MAX_DOC_BYTES
              and info["limits"]["max_depth"] == config.MAX_DEPTH,
              "info advertises limits", info.get("limits"))
        codes = {t["code"] for t in info["allowed_types"]}
        check(codes == {"0x02", "0x03", "0x05", "0x08", "0x10", "0x12"},
              "info lists exactly the six allowed type codes", codes)

        nested = (SAMPLES / "nested_valid.bson").read_bytes()
        status, resp, _ = cli.upload_bson(nested, "ticket-nested-1")
        check(status == 200 and resp.get("version") == 1,
              "upload nested sample -> version 1", (status, resp))
        check(resp.get("documents_total") == 3
              and resp.get("documents_in_batch") == 3,
              "three documents committed", resp)

        status, replay, _ = cli.upload_bson(nested, "ticket-nested-1")
        check(status == 200 and replay.get("version") == 1
              and replay.get("idempotent") is True,
              "same ticket + same bytes returns original version", replay)

        status, conflict, _ = cli.upload_bson(
            nested + b"\x00", "ticket-nested-1")
        check(status == 409 and conflict.get("error") == "request_id_conflict"
              and conflict.get("original_version") == 1,
              "same ticket + changed payload -> 409 with original version",
              (status, conflict))

        # Query-string ticket + alias path + auto-generated ticket.
        status, qbody, _qh = cli.raw(
            "POST", "/bson?request_id=ticket-query-1", nested,
            {"Content-Type": "application/bson"})
        qresp = json.loads(qbody.decode())
        check(status == 200 and qresp.get("version") == 2,
              "query-param ticket and /bson alias work", (status, qresp))

        status, auto, _ = cli.upload_bson(
            encode_document([("_id", "auto-1"), ("v", 1)]))
        check(status == 200 and auto.get("ticket_generated") is True
              and auto.get("request_id", "").startswith("srv-"),
              "missing ticket is auto-generated and returned", auto)
        auto_ticket = auto["request_id"]
        status, replay_auto, _ = cli.upload_bson(
            encode_document([("_id", "auto-1"), ("v", 1)]), auto_ticket)
        check(replay_auto.get("idempotent") is True
              and replay_auto.get("version") == auto["version"],
              "auto-generated ticket is replayable", replay_auto)

        # JSON envelope with base64.
        env_doc = encode_document([("_id", "envelope-1"), ("ok", True)])
        envelope = {"request_id": "ticket-envelope-1",
                    "bson_base64": __import__("base64").b64encode(env_doc).decode()}
        status, env_resp, _ = cli.json_call(
            "POST", "/api/v1/upload", envelope)
        check(status == 200 and env_resp.get("version") == 4
              and env_resp.get("request_id") == "ticket-envelope-1",
              "JSON base64 envelope upload works", (status, env_resp))

        st = cli.stats()
        check(st["version"] == 4 and st["documents"] == 5
              and st["live_bytes"] > 0,
              "stats version/documents/live_bytes", st)
    finally:
        stop_inproc(store, httpd)


def phase_malformed(tmp: Path) -> None:
    section("2. malformed samples: reason + offset, whole-batch rejection")
    data_dir = tmp / "store-mal"
    store, httpd, cli = start_inproc(str(data_dir))
    try:
        good = encode_document([("_id", "good-1"), ("n", Int32(1))])
        status, resp, _ = cli.upload_bson(good, "good-before")
        check(status == 200 and resp["version"] == 1, "baseline good upload v1")

        manifest = json.loads((SAMPLES / "MANIFEST.json").read_text())
        expected = {e["file"].split("/")[-1]: e["actual"]
                    for e in manifest["malformed"]}
        for path in MALFORMED:
            data = path.read_bytes()
            ticket = f"mal-{path.stem}"
            status, obj, _ = cli.upload_bson(data, ticket)
            exp = expected.get(path.name, {})
            ok_status = 400 <= status < 500
            ok_code = obj.get("code") == exp.get("code")
            ok_off = isinstance(obj.get("offset"), int) and \
                obj["offset"] == exp.get("offset")
            check(ok_status and ok_code and ok_off,
                  f"{path.name}: HTTP {status} code={obj.get('code')} "
                  f"offset={obj.get('offset')} (manifest "
                  f"{exp.get('code')}@{exp.get('offset')}) reason="
                  f"{str(obj.get('reason'))[:60]}",
                  obj if not (ok_status and ok_code and ok_off) else None)

        st = cli.stats()
        check(st["version"] == 1 and st["documents"] == 1
              and st["receipts"] == 1,
              "all malformed batches rejected: version/docs/receipts unchanged",
              st)
        status, health, _ = cli.json_call("GET", "/healthz")
        check(status == 200, "process still serves after malformed flood")

        # A brand-new ticket with an empty body is the empty-stream case too.
        status, obj, _ = cli.upload_bson(b"", "empty-direct")
        check(status == 400 and obj.get("code") == "empty_stream"
              and obj.get("offset") == 0, "direct empty POST -> empty_stream@0", obj)

        # Huge declared length must fail at the length prefix without allocating.
        huge = struct.pack("<i", 0x7FFFFFFF)
        t0 = time.time()
        status, obj, _ = cli.upload_bson(huge, "huge-declared")
        dt = time.time() - t0
        check(status == 400 and obj.get("code") == "document_too_large"
              and obj.get("offset") == 0 and dt < 5,
              "2GiB declared length rejected immediately at offset 0",
              (status, obj, f"{dt:.2f}s"))
    finally:
        stop_inproc(store, httpd)


def phase_batch_and_delete(tmp: Path) -> None:
    section("3. batch last-wins, overwrite, dot-path deletion semantics")
    data_dir = tmp / "store-batch"
    store, httpd, cli = start_inproc(str(data_dir), compact_every=1000)
    try:
        # Same _id three times in one batch -> last document wins.
        batch = b"".join([
            encode_document([("_id", "dup"), ("v", Int32(1)), ("stage", "first")]),
            encode_document([("_id", "other"), ("v", Int64(2))]),
            encode_document([("_id", "dup"), ("v", Int64(3)),
                             ("stage", "last"), ("bin", Binary(b"\x00\x01\x02", 0x07))]),
        ])
        status, resp, _ = cli.upload_bson(batch, "batch-last-wins")
        check(status == 200 and resp["version"] == 1
              and resp["documents_in_batch"] == 3
              and resp["distinct_ids"] == 2,
              "batch of 3 with repeated _id -> 2 distinct, last wins", resp)

        status, data, hdrs = cli.raw("GET", "/api/v1/documents/dup")
        check(status == 200 and hdrs.get("content-type") == "application/bson",
              "GET single document returns raw BSON")
        doc = decode_document(data)
        check(isinstance(doc["v"], Int64) and int(doc["v"]) == 3
              and doc["stage"] == "last"
              and doc["bin"].subtype == 0x07 and bytes(doc["bin"].data) == b"\x00\x01\x02",
              "last occurrence stored with int64 width and binary subtype",
              {k: repr(v)[:50] for k, v in doc.items()})

        # Overwrite same _id in a later request.
        over = encode_document([("_id", "dup"), ("v", Int32(99)),
                                ("stage", "overwritten")])
        status, resp, _ = cli.upload_bson(over, "overwrite-dup")
        check(status == 200 and resp["version"] == 2 and resp["documents_total"] == 2,
              "same _id overwrite creates new version, count stable", resp)
        _, data, _ = cli.raw("GET", "/api/v1/documents/dup")
        doc = decode_document(data)
        check(isinstance(doc["v"], Int32) and int(doc["v"]) == 99
              and doc["stage"] == "overwritten" and "bin" not in doc,
              "overwrite replaces the whole document (raw bytes)")

        # Seed a document with nested fields for deletion.
        seed = encode_document([
            ("_id", "deldoc"),
            ("keep_top", "k"),
            ("num", Int64(1234567890123)),
            ("obj", [
                ("a", "A"),
                ("b", [("c", Int32(7)), ("d", "D")]),
                ("remove_me", "bye"),
            ]),
        ])
        cli.upload_bson(seed, "seed-del")

        status, resp, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "del-1",
            "operations": [{"_id": "deldoc", "path": "obj.remove_me"}],
        })
        check(status == 200 and resp["version"] == 4
              and resp["documents_rewritten"] == 1,
              "dot-path delete commits new version", (status, resp))

        _, new_bytes, _ = cli.raw("GET", "/api/v1/documents/deldoc")
        new_doc = decode_document(new_bytes)
        check("remove_me" not in new_doc["obj"], "target field removed")
        check(new_doc["obj"]["a"] == "A"
              and isinstance(new_doc["obj"]["b"]["c"], Int32)
              and int(new_doc["obj"]["b"]["c"]) == 7
              and new_doc["obj"]["b"]["d"] == "D"
              and isinstance(new_doc["num"], Int64),
              "sibling fields, nested types and widths retained")
        # Key order preserved at the edited level.
        from bsonarchive.bson import _iter_elements
        keys = [k for k, *_ in _iter_elements(new_bytes)]
        check(keys == ["_id", "keep_top", "num", "obj"],
              "top-level key order preserved", keys)
        obj_bytes = new_bytes  # whole doc; check nested order via scanner
        nested = None
        for k, t, tp, vs, ve in _iter_elements(new_bytes):
            if k == "obj":
                nested = new_bytes[vs:ve]
        nkeys = [k for k, *_ in _iter_elements(nested)]
        check(nkeys == ["a", "b"], "edited nested level key order preserved", nkeys)

        # Recompute length consistency.
        check(struct.unpack_from("<i", new_bytes, 0)[0] == len(new_bytes),
              "outer length recomputed")
        for k, t, tp, vs, ve in _iter_elements(new_bytes):
            if t == 0x03:
                sub = new_bytes[vs:ve]
                check(struct.unpack_from("<i", sub, 0)[0] == len(sub),
                      f"nested length for {k} recomputed")

        # Idempotent delete replay + conflict.
        status, rep, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "del-1",
            "operations": [{"_id": "deldoc", "path": "obj.remove_me"}],
        })
        check(status == 200 and rep["version"] == 4 and rep["idempotent"] is True,
              "delete ticket replay returns original version", rep)
        status, conf, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "del-1",
            "operations": [{"_id": "deldoc", "path": "obj.a"}],
        })
        check(status == 409 and conf["original_version"] == 4,
              "delete ticket reused with changed ops -> 409", (status, conf))

        # Forbidden top-level _id deletion.
        status, obj, _ = cli.json_call("DELETE",
                                       "/api/v1/documents/deldoc/fields?path=_id",
                                       headers={"X-Request-Id": "del-id-forbidden"})
        check(status == 400 and obj["code"] == "forbidden_top_level_id_delete",
              "DELETE ?path=_id forbidden", (status, obj))

        # Batch atomicity: one good op + one missing _id -> nothing applied.
        before = cli.stats()["version"]
        status, obj, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "del-atomic-bad",
            "operations": [
                {"_id": "deldoc", "path": "obj.a"},
                {"_id": "ghost", "path": "x"},
            ],
        })
        check(status == 404 and obj["code"] == "document_not_found"
              and obj.get("op_index") == 1,
              "delete batch with missing _id -> 404 with op index", (status, obj))
        after = cli.stats()["version"]
        check(before == after, "failed delete batch bumps no version")
        _, still, _ = cli.raw("GET", "/api/v1/documents/deldoc")
        check(decode_document(still)["obj"]["a"] == "A",
              "valid op in rejected batch was not applied")

        # Missing dot segment -> 400 with reason.
        status, obj, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "del-missing-path",
            "operations": [{"_id": "deldoc", "path": "obj.nope.deep"}],
        })
        check(status == 400 and obj["code"] == "field_not_found",
              "missing dot path -> field_not_found", (status, obj))

        # DELETE single-field route with header ticket.
        status, resp, _ = cli.raw(
            "DELETE", "/api/v1/documents/deldoc/fields?path=obj.a",
            headers={"X-Request-Id": "del-single-1"})
        parsed = json.loads(resp.decode())
        check(status == 200 and parsed["version"] == after + 1,
              "DELETE single field route works", (status, parsed))
        _, new_bytes2, _ = cli.raw("GET", "/api/v1/documents/deldoc")
        d2 = decode_document(new_bytes2)
        check("a" not in d2["obj"] and d2["obj"]["b"]["d"] == "D",
              "single-field delete removed obj.a only")
    finally:
        stop_inproc(store, httpd)


def phase_roundtrip(tmp: Path) -> None:
    section("4. export locks version and re-imports into empty store identically")
    src_dir = tmp / "store-src"
    dst_dir = tmp / "store-dst"
    src_store, src_httpd, src = start_inproc(str(src_dir), compact_every=1000)
    dst_store, dst_httpd, dst = start_inproc(str(dst_dir), compact_every=1000)
    try:
        nested = (SAMPLES / "nested_valid.bson").read_bytes()
        status, resp, _ = src.upload_bson(nested, "rt-1")
        check(status == 200 and resp["version"] == 1, "source uploaded nested")
        # Delete one field so the export contains rewritten bytes.
        src.json_call("POST", "/api/v1/delete", {
            "request_id": "rt-del",
            "operations": [{"_id": "root-002", "path": "meta.b"}],
        })
        status, exported, hdrs = src.export()
        check(status == 200 and hdrs.get("x-export-version") == "2"
              and hdrs.get("x-document-count") == "3"
              and hdrs.get("content-length") == str(len(exported)),
              "export headers carry locked version/count/length", hdrs)
        # Validate via a temp file (the codec validator takes a path).
        exp_path = tmp / "export-src.bson"
        exp_path.write_bytes(exported)
        recs = validate_stream(str(exp_path),
                               max_doc_bytes=config.MAX_DOC_BYTES,
                               max_depth=config.MAX_DEPTH)
        check([r.id for r in recs] == ["root-001", "root-002", "root-003"],
              "export documents sorted by _id", [r.id for r in recs])

        # Re-import the export into an empty store, document by document.
        status, imp, _ = dst.upload_bson(exported, "reimport-1")
        check(status == 200 and imp["version"] == 1 and imp["documents_total"] == 3,
              "re-import into empty store accepts the export", imp)
        status, exported2, hdrs2 = dst.export()
        check(status == 200 and exported2 == exported,
              "re-export after re-import is byte-identical to source export")

        # Per-document raw byte equality.
        src_docs = {r.id: exported[r.offset:r.offset + r.length] for r in recs}
        exp2_path = tmp / "export-dst.bson"
        exp2_path.write_bytes(exported2)
        recs2 = validate_stream(str(exp2_path),
                                max_doc_bytes=config.MAX_DOC_BYTES,
                                max_depth=config.MAX_DEPTH)
        dst_docs = {r.id: exported2[r.offset:r.offset + r.length] for r in recs2}
        check(set(src_docs) == set(dst_docs)
              and all(src_docs[k] == dst_docs[k] for k in src_docs),
              "every re-imported document is byte-for-byte identical")

        # Versioned export of an older current? Request future -> 400.
        status, _d, _ = src.raw("GET", "/api/v1/export?version=999")
        check(status == 400, "export of future version -> 400", status)
    finally:
        stop_inproc(src_store, src_httpd)
        stop_inproc(dst_store, dst_httpd)


def _write_tmp(tmp: Path, data: bytes) -> str:  # pragma: no cover
    p = tmp / "_tmp_export.bson"
    p.write_bytes(data)
    return str(p)


def phase_concurrency_compaction(tmp: Path) -> None:
    section("5. slow export pinned across writes/deletes/compaction; disk budget")
    data_dir = tmp / "store-conc"
    store, httpd, cli = start_inproc(str(data_dir), compact_every=1000)
    try:
        # A sizeable deterministic document keeps the slow drain alive.
        big_blob = bytes((i * 13 + 1) & 0xFF for i in range(2 * 1024 * 1024))
        big_doc = encode_document([
            ("_id", "big-one"), ("blob", Binary(big_blob, 0x00)),
            ("tag", "pin-test"),
        ])
        status, resp, _ = cli.upload_bson(big_doc, "conc-big")
        check(status == 200, "upload 2 MiB document for slow export")

        seed = encode_document([
            ("_id", "root-003"), ("note", "will-be-deleted"),
            ("keep", Int64(1)),
        ])
        cli.upload_bson(seed, "conc-seed")
        cli.upload_bson(encode_document([("_id", "b2"), ("x", "y")]), "conc-b2")

        v0 = cli.stats()["version"]
        status, expected, hdrs = cli.export()
        check(status == 200 and hdrs.get("x-export-version") == str(v0),
              f"baseline export locked at v{v0}")

        slow = SlowExport(cli.port, chunk=16384, delay=0.025)
        slow.start()
        slow.started.wait(timeout=10)
        check(slow.error is None and slow.export_version == v0,
              "slow export header pins the starting version",
              (slow.error, slow.export_version, v0))

        # Concurrent writes + deletes + compaction while the stream drains.
        for i in range(12):
            doc = encode_document([("_id", f"cc-{i:03d}"),
                                   ("i", Int64(1000 + i)),
                                   ("pad", f"payload-{i}" * 8)])
            st, r, _ = cli.upload_bson(doc, f"cc-w-{i:03d}")
            check(st == 200, f"concurrent write cc-{i:03d}") if i == 0 else None
        st, r, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "cc-del-1",
            "operations": [{"_id": "root-003", "path": "note"}],
        })
        check(st == 200 and r["version"] > v0, "concurrent delete committed", r)
        st, r, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200 and r.get("compacted") is True,
              "compaction runs while export is streaming")
        # A second compaction after more writes.
        for i in range(8):
            cli.upload_bson(encode_document(
                [("_id", f"hot-{i % 3}"), ("seq", Int32(i)),
                 ("blob", Binary(bytes([i & 0xFF]) * 4096, 0x00))]),
                f"cc-hot-{i}")
        cli.json_call("POST", "/api/v1/compact", {})

        slow.join(timeout=90)
        check(not slow.is_alive() and slow.error is None,
              "slow export drained without error", slow.error)
        got = bytes(slow.body)
        check(got == expected,
              "pinned export body is byte-identical to the v0 snapshot "
              "despite concurrent writes/deletes/compaction",
              f"got {len(got)} expected {len(expected)}")

        # Wait for the pin to be released, then a final drain compaction + GC.
        deadline = time.time() + 10
        while time.time() < deadline and cli.stats()["pinned_exports"] > 0:
            time.sleep(0.1)
        st = cli.stats()
        check(st["pinned_exports"] == 0, "export pin released", st["pinned_exports"])
        status, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(status == 200, "final compaction after drain")
        st = cli.stats()
        live = st["live_bytes"]
        vol = st["volume_bytes"]
        budget = int(live * 1.2 + 2 * 1024 * 1024)
        check(vol <= budget,
              f"post-drain volume {vol} <= 1.2*live({live}) + 2MiB = {budget}",
              {"volume": vol, "live": live, "ratio": round(vol / max(live, 1), 3)})
        check(st["compaction"]["active"] is False, "compaction idle")

        # Current export now includes all concurrent docs and reflects deletes.
        status, cur, hdrs = cli.export()
        recs_path = tmp / "conc-current.bson"
        recs_path.write_bytes(cur)
        recs = validate_stream(str(recs_path),
                                max_doc_bytes=config.MAX_DOC_BYTES,
                                max_depth=config.MAX_DEPTH)
        ids = {r.id for r in recs}
        check({f"cc-{i:03d}" for i in range(12)} <= ids,
              "current export contains all concurrent writes")
        check("big-one" in ids and "root-003" in ids, "pre-existing docs survive")
        _, root3, _ = cli.raw("GET", "/api/v1/documents/root-003")
        d3 = decode_document(root3)
        check("note" not in d3 and d3["keep"] == Int64(1),
              "concurrent delete visible in current state")
        # Big binary intact after compaction rewrites.
        _, big, _ = cli.raw("GET", "/api/v1/documents/big-one")
        dbig = decode_document(big)
        check(bytes(dbig["blob"].data) == big_blob
              and dbig["blob"].subtype == 0x00,
              "2 MiB binary survives compaction byte-identical")
    finally:
        stop_inproc(store, httpd)


def phase_disk_garbage(tmp: Path) -> None:
    section("6. update garbage reclaimed: volume budget after compaction")

    # 6a) Deterministic accumulation with the maintenance reaper disabled:
    #     40 overwrites leave 40 superseded segment files; one sync
    #     compaction+GC must remove all of them and meet the budget.
    data_dir = tmp / "store-garbage"
    store, httpd, cli = start_inproc(str(data_dir), compact_every=1000,
                                     start_maint=False)
    try:
        for i in range(40):
            doc = encode_document([
                ("_id", "hot"), ("seq", Int64(i)),
                ("blob", Binary(bytes((i + j) & 0xFF for j in range(128 * 1024)),
                                0x00)),
            ])
            st, r, _ = cli.upload_bson(doc, f"hot-update-{i:03d}")
            assert st == 200, (st, r)
        before = cli.stats()
        check(before["version"] == 40 and before["documents"] == 1,
              "40 overwrites -> version 40, one document", before)
        check(before["volume_bytes"] > before["live_bytes"] * 20,
              "without reaper, garbage segments make volume far exceed live",
              {"vol": before["volume_bytes"], "live": before["live_bytes"]})

        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200 and comp["compaction_result"]["gc_removed"] == 40,
              "compaction removes all 40 superseded segment files",
              comp["compaction_result"])
        after = cli.stats()
        budget = int(after["live_bytes"] * 1.2 + 2 * 1024 * 1024)
        check(after["volume_bytes"] <= budget,
              f"after compaction volume {after['volume_bytes']} <= budget {budget}",
              {"vol": after["volume_bytes"], "live": after["live_bytes"]})
        _, hot, _ = cli.raw("GET", "/api/v1/documents/hot")
        d = decode_document(hot)
        check(int(d["seq"]) == 39 and len(d["blob"].data) == 128 * 1024,
              "latest hot document intact after GC")

        # Async scheduling path: endpoint returns 202 and the wake event is
        # armed; draining compaction directly (the maintenance worker's job)
        # advances the run counter.
        runs_before = after["compaction"]["runs"]
        st, r, _ = cli.json_call("POST", "/api/v1/compact?async=1", {})
        check(st == 202 and r.get("compaction") == "scheduled",
              "async compact scheduled -> 202", (st, r))
        check(store._compact_wake.is_set(), "compaction wake event armed")
        result = store.compact_and_gc()
        st2 = cli.stats()
        check(st2["compaction"]["runs"] == runs_before + 1
              and st2["compaction"]["active"] is False,
              "drained background compaction run recorded and idle", result)
    finally:
        stop_inproc(store, httpd)

    # 6b) With the maintenance reaper running (default deployment),
    #     superseded segments are reclaimed continuously; the explicit
    #     end-of-workload compaction still lands inside the budget.
    data_dir2 = tmp / "store-garbage-live"
    store2, httpd2, cli2 = start_inproc(str(data_dir2), compact_every=1000)
    try:
        for i in range(24):
            doc = encode_document([
                ("_id", "hot2"), ("seq", Int64(i)),
                ("blob", Binary(bytes((i + j) & 0xFF for j in range(64 * 1024)),
                                0x00)),
            ])
            st, r, _ = cli2.upload_bson(doc, f"live-hot-{i:03d}")
            assert st == 200, (st, r)
        deadline = time.time() + 5
        while time.time() < deadline and cli2.stats()["volume_bytes"] > \
                cli2.stats()["live_bytes"] * 3 + 2 * 1024 * 1024:
            time.sleep(0.2)
        st, comp, _ = cli2.json_call("POST", "/api/v1/compact", {})
        check(st == 200 and comp["compacted"] is True,
              "live-reaper store: final compaction succeeds")
        after = cli2.stats()
        budget = int(after["live_bytes"] * 1.2 + 2 * 1024 * 1024)
        check(after["volume_bytes"] <= budget,
              f"live-reaper post-compact volume {after['volume_bytes']} <= "
              f"budget {budget}",
              {"vol": after["volume_bytes"], "live": after["live_bytes"]})
        _, hot, _ = cli2.raw("GET", "/api/v1/documents/hot2")
        check(int(decode_document(hot)["seq"]) == 23,
              "latest document intact under continuous reaping")
    finally:
        stop_inproc(store2, httpd2)


def phase_restart_durability(tmp: Path) -> None:
    section("7. repeated SIGKILL restarts preserve receipts; versions keep growing")
    data_dir = tmp / "store-restart"
    port = free_port()
    proc, log = start_subproc(data_dir, port)
    cli = Client(port)
    try:
        nested = (SAMPLES / "nested_valid.bson").read_bytes()
        st, r, _ = cli.upload_bson(nested, "rst-nested")
        check(st == 200 and r["version"] == 1, "restart-store: nested v1")
        batch = encode_document([("_id", "rst-a"), ("v", Int32(1))]) + \
            encode_document([("_id", "rst-b"), ("v", Int64(2))])
        st, r, _ = cli.upload_bson(batch, "rst-batch")
        check(st == 200 and r["version"] == 2 and r["documents_total"] == 5,
              "restart-store: batch v2 (5 docs)", r)
        st, r, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "rst-del",
            "operations": [{"_id": "root-002", "path": "meta.a"}],
        })
        check(st == 200 and r["version"] == 3, "restart-store: delete v3", r)
        st0 = cli.stats()
        check(st0["version"] == 3 and st0["documents"] == 5, "pre-kill stats", st0)

        for cycle in range(3):
            kill_hard(proc)
            proc, log = start_subproc(data_dir, port)
            cli = Client(port)
            exp_v = 3 + cycle
            exp_docs = 5 + cycle
            st = cli.stats()
            check(st["version"] == exp_v and st["documents"] == exp_docs,
                  f"cycle {cycle+1}: after SIGKILL restart version={exp_v} "
                  f"docs={exp_docs}", st)
            st, r, _ = cli.upload_bson(nested, "rst-nested")
            check(st == 200 and r["version"] == 1 and r["idempotent"] is True,
                  f"cycle {cycle+1}: old write receipt replays to v1", r)
            st, r, _ = cli.json_call("POST", "/api/v1/delete", {
                "request_id": "rst-del",
                "operations": [{"_id": "root-002", "path": "meta.a"}],
            })
            check(st == 200 and r["version"] == 3 and r["idempotent"] is True,
                  f"cycle {cycle+1}: old delete receipt replays to v3", r)
            st, r, _ = cli.upload_bson(
                encode_document([("_id", f"rst-new-c{cycle}"), ("c", cycle)]),
                f"rst-new-{cycle}")
            expected_v = 4 + cycle
            check(st == 200 and r["version"] == expected_v
                  and r["documents_total"] == 6 + cycle,
                  f"cycle {cycle+1}: new write continues at v{expected_v}", r)
            if cycle == 1:
                st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
                check(st == 200 and comp["compacted"] is True,
                      "compaction before a kill cycle")

        # Final restart after a compaction boundary and the last new write (v6).
        kill_hard(proc)
        proc, log = start_subproc(data_dir, port)
        cli = Client(port)
        st = cli.stats()
        check(st["version"] == 6 and st["documents"] == 8,
              "final restart: version 6 and 8 docs recovered across compact", st)
        status, data, _ = cli.raw("GET", "/api/v1/export")
        check(status == 200 and len(data) > 0, "export after all restarts works")
        # The deleted field stays deleted across restarts/compaction.
        _, root2, _ = cli.raw("GET", "/api/v1/documents/root-002")
        d2 = decode_document(root2)
        check("a" not in d2["meta"], "delete survived kill/restart/compaction")
        log.flush()
        log_text = (data_dir / "server.log").read_text(errors="replace")
        check("Traceback (most recent call last)" not in log_text,
              "server log has no unhandled tracebacks",
              log_text[-500:] if "Traceback" in log_text else None)
    finally:
        kill_hard(proc)
        log.close()


def phase_memory(tmp: Path) -> None:
    section("8. streaming memory: large total stream and declared-length attack")
    data_dir = tmp / "store-mem"
    port = free_port()
    proc, log = start_subproc(data_dir, port)
    cli = Client(port, timeout=120)
    big_files: list[Path] = []
    try:
        baseline = read_rss(proc)
        check(baseline > 0, f"server RSS readable: {baseline/1024:.1f} MiB")

        def make_stream(path: Path, prefix: str, docs: int = 6000,
                         blob_size: int = 8192) -> None:
            with open(path, "wb") as fh:
                for i in range(docs):
                    doc = encode_document([
                        ("_id", f"{prefix}-{i:05d}"),
                        ("seq", Int64(i)),
                        ("blob", Binary(bytes([i & 0xFF]) * blob_size, 0x00)),
                        ("name", f"doc-{prefix}-{i:05d}"),
                    ])
                    fh.write(doc)

        f1 = tmp / "mem-stream-1.bson"
        f2 = tmp / "mem-stream-2.bson"
        make_stream(f1, "mem1")
        make_stream(f2, "mem2")
        size1 = f1.stat().st_size
        check(size1 > 40 * 1024 * 1024, f"first stream ~{size1/1e6:.1f} MB on disk")

        def curl_upload(path: Path, ticket: str) -> dict:
            cmd = ["curl", "-s", "-S", "--max-time", "180",
                   "-X", "POST", f"http://127.0.0.1:{port}/api/v1/bson",
                   "-H", "Content-Type: application/bson",
                   "-H", f"X-Request-Id: {ticket}",
                   "--data-binary", f"@{path}",
                   "-w", "\n__HTTP__%{http_code}"]
            out = subprocess.run(cmd, capture_output=True, timeout=200)
            text = out.stdout.decode("utf-8", "replace")
            body, _, code = text.rpartition("\n__HTTP__")
            try:
                return {"http": int(code.strip()), **json.loads(body)}
            except Exception:
                return {"http": code, "raw": body[:300], "stderr": out.stderr[:300]}

        r1 = curl_upload(f1, "mem-ticket-1")
        rss1 = read_rss(proc)
        check(r1.get("http") == 200 and r1.get("version") == 1
              and r1.get("documents_total") == 6000,
              "upload 48 MB / 6000 docs", r1)
        check(rss1 < 250 * 1024 * 1024,
              f"RSS after 48 MB stream {rss1/1024/1024:.1f} MiB < 250 MiB",
              rss1)

        r2 = curl_upload(f2, "mem-ticket-2")
        rss2 = read_rss(proc)
        check(r2.get("http") == 200 and r2.get("version") == 2
              and r2.get("documents_total") == 12000,
              "second 48 MB stream -> 12000 docs", r2)
        check(rss2 < 250 * 1024 * 1024,
              f"RSS after 96 MB total {rss2/1024/1024:.1f} MiB < 250 MiB", rss2)
        check(rss2 - rss1 < 60 * 1024 * 1024,
              f"RSS growth across second 48 MB stream only "
              f"{(rss2-rss1)/1024/1024:.1f} MiB (not proportional to total)",
              {"rss1_mib": round(rss1/1048576, 1),
               "rss2_mib": round(rss2/1048576, 1)})

        # Random-access integrity of a late document after all streaming.
        status, data, _ = cli.raw("GET", "/api/v1/documents/mem2-05999")
        d = decode_document(data)
        check(status == 200 and int(d["seq"]) == 5999
              and bytes(d["blob"].data) == bytes([5999 & 0xFF]) * 8192,
              "late large-binary document intact")

        # Declared-length attack against the live subprocess.
        status, obj, _ = cli.upload_bson(struct.pack("<i", 0x7FFFFFFF),
                                         "mem-huge")
        check(status == 400 and obj.get("code") == "document_too_large",
              "huge declared length rejected on subprocess", (status, obj))
        rss3 = read_rss(proc)
        check(rss3 < 250 * 1024 * 1024,
              f"RSS still bounded after attack {rss3/1024/1024:.1f} MiB")

        st = cli.stats()
        check(st["documents"] == 12000 and st["version"] == 2,
              "memory-store stats correct after all traffic", st)
    finally:
        kill_hard(proc)
        log.close()


def phase_aliases_samples(tmp: Path) -> None:
    section("9. route aliases, sample files and receipts endpoint")
    data_dir = tmp / "store-alias"
    store, httpd, cli = start_inproc(str(data_dir))
    try:
        for path in ("/healthz", "/health", "/api/health", "/api/v1/health"):
            st, _, _ = cli.raw("GET", path)
            check(st == 200, f"health alias {path}")
        for path in ("/stats", "/api/stats", "/api/v1/stats", "/api/v1/state"):
            st, obj, _ = cli.json_call("GET", path)
            check(st == 200 and obj.get("ok") is True, f"stats alias {path}")
        st, data, hdrs = cli.raw("GET", "/samples/MANIFEST.json")
        check(st == 200 and json.loads(data)["bson_spec"] == "BSON 1.1",
              "sample manifest served over HTTP")
        st, data, hdrs = cli.raw("GET", "/samples/nested_valid.bson")
        check(st == 200 and hdrs.get("content-type") == "application/bson"
              and len(data) == (SAMPLES / "nested_valid.bson").stat().st_size,
              "nested sample served as application/bson")
        st, _, _ = cli.raw("GET", "/samples/../../etc/passwd")
        check(st in (400, 404), "path traversal on samples blocked", st)

        cli.upload_bson((SAMPLES / "nested_valid.bson").read_bytes(),
                         "alias-receipt")
        st, rec, _ = cli.json_call("GET", "/api/v1/receipts/alias-receipt")
        check(st == 200 and rec["receipt"]["version"] == 1
              and rec["receipt"]["body_sha256"], "receipt lookup returns record")
        st, rec, _ = cli.json_call("GET", "/api/v1/receipts/nope")
        check(st == 404, "unknown receipt -> 404")

        # Unknown route -> 404 JSON, not a crash.
        st, obj, _ = cli.json_call("GET", "/api/v1/does-not-exist")
        check(st == 404 and obj["code"] == "not_found", "unknown route 404")
    finally:
        stop_inproc(store, httpd)


def phase_delete_accumulation(tmp: Path) -> None:
    section("10. same-batch same-_id deletes accumulate; deleted paths -> 400")
    data_dir = tmp / "store-delacc"
    store, httpd, cli = start_inproc(str(data_dir), compact_every=1000)
    try:
        seed = encode_document([
            ("_id", "multi"), ("keep", "K"),
            ("obj", [("a", "A"), ("b", [("x", Int32(1)), ("y", "Y")]),
                     ("c", "C")]),
            ("top1", "T1"), ("top2", "T2"),
        ])
        status, resp, _ = cli.upload_bson(seed, "acc-seed")
        check(status == 200 and resp["version"] == 1, "seed v1", (status, resp))

        status, resp, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "acc-del-1",
            "operations": [
                {"_id": "multi", "path": "obj.a"},
                {"_id": "multi", "path": "obj.b.x"},
                {"_id": "multi", "path": "top1"},
            ],
        })
        check(status == 200 and resp["version"] == 2
              and resp["documents_rewritten"] == 1,
              "three ops on one _id commit as one version", (status, resp))
        _, data, _ = cli.raw("GET", "/api/v1/documents/multi")
        dd = decode_document(data)
        check("a" not in dd["obj"] and "x" not in dd["obj"]["b"]
              and dd["obj"]["b"]["y"] == "Y" and dd["obj"]["c"] == "C"
              and "top1" not in dd and dd["top2"] == "T2" and dd["keep"] == "K",
              "earlier deletions in the same batch are not lost", dd)

        status, resp, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "acc-del-1",
            "operations": [
                {"_id": "multi", "path": "obj.a"},
                {"_id": "multi", "path": "obj.b.x"},
                {"_id": "multi", "path": "top1"},
            ],
        })
        check(status == 200 and resp["version"] == 2
              and resp["idempotent"] is True,
              "accumulated delete ticket replays to its version", resp)

        status, obj, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "acc-del-2",
            "operations": [{"_id": "multi", "path": "obj.a"}],
        })
        check(status == 400 and obj.get("code") == "field_not_found",
              "re-delete of a removed path -> 400", (status, obj))

        before = cli.stats()["version"]
        status, obj, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "acc-del-3",
            "operations": [
                {"_id": "multi", "path": "obj"},
                {"_id": "multi", "path": "obj.c"},
            ],
        })
        check(status == 400 and obj.get("code") == "field_not_found",
              "sub-path of batch-deleted subtree -> 400 whole batch",
              (status, obj))
        check(cli.stats()["version"] == before,
              "rejected batch bumps no version")
        status, rec, _ = cli.json_call("GET", "/api/v1/receipts/acc-del-3")
        check(status == 404, "rejected batch leaves no receipt", (status, rec))
        _, data, _ = cli.raw("GET", "/api/v1/documents/multi")
        check("obj" in decode_document(data),
              "rejected batch applied nothing (obj intact)")

        status, resp, _ = cli.json_call("POST", "/api/v1/delete", {
            "request_id": "acc-del-3",
            "operations": [{"_id": "multi", "path": "top2"}],
        })
        check(status == 200 and resp["version"] == before + 1,
              "unconsumed ticket reusable for a valid batch", (status, resp))
    finally:
        stop_inproc(store, httpd)


def phase_export_retention_metadata(tmp: Path) -> None:
    section("11. post-boundary versions stay exportable; metadata bounded")
    data_dir = tmp / "store-retain"
    store, httpd, cli = start_inproc(str(data_dir), compact_every=1000,
                                     start_maint=False)
    try:
        for i in range(60):
            doc = encode_document([
                ("_id", f"hot-{i % 3}"), ("seq", Int64(i)),
                ("blob", Binary(bytes((i + j) & 0xFF for j in range(2048)),
                                0x00)),
            ])
            st, r, _ = cli.upload_bson(doc, f"ret-{i:03d}")
            assert st == 200, (st, r)
        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200, "compaction after 60 updates", (st, comp))
        boundary = cli.stats()["compaction"]["compacted_version"]
        check(boundary == 60, "compaction boundary at 60", boundary)

        for i in range(60, 70):
            doc = encode_document([
                ("_id", f"hot-{i % 3}"), ("seq", Int64(i)),
                ("blob", Binary(bytes([i & 0xFF]) * 2048, 0x00)),
            ])
            st, r, _ = cli.upload_bson(doc, f"ret-{i:03d}")
            assert st == 200, (st, r)

        ok = True
        for v in range(60, 71):
            st, _data, hdrs = cli.export(version=v)
            if st != 200 or hdrs.get("x-export-version") != str(v):
                ok = False
        check(ok, "every version >= boundary exports (no bogus 409)")
        st, _d, _ = cli.export(version=59)
        check(st == 409, "version older than boundary -> 409", st)

        st, data, _ = cli.export(version=65)
        exp_path = tmp / "ret-v65.bson"
        exp_path.write_bytes(data)
        recs = validate_stream(str(exp_path),
                               max_doc_bytes=config.MAX_DOC_BYTES,
                               max_depth=config.MAX_DEPTH)
        got = {r.id: decode_document(data[r.offset:r.offset + r.length])
               for r in recs}
        check(int(got["hot-0"]["seq"]) == 63
              and int(got["hot-1"]["seq"]) == 64
              and int(got["hot-2"]["seq"]) == 62,
              "historical version content exact",
              {k: int(v["seq"]) for k, v in got.items()})

        st = cli.stats()
        check(st["receipts"] == 70, "all receipts retained", st["receipts"])
        meta_bytes = sum(f.stat().st_size
                         for f in (data_dir / "meta").glob("*.json"))
        check(meta_bytes < 512 * 1024,
              f"metadata bounded after compaction ({meta_bytes} bytes)",
              meta_bytes)
        budget = int(st["live_bytes"] * 1.2 + 2 * 1024 * 1024)
        check(st["volume_bytes"] <= budget,
              "volume within budget after compaction",
              {"vol": st["volume_bytes"], "budget": budget})

        first_doc = encode_document([
            ("_id", "hot-0"), ("seq", Int64(0)),
            ("blob", Binary(bytes((0 + j) & 0xFF for j in range(2048)), 0x00)),
        ])
        st, r, _ = cli.upload_bson(first_doc, "ret-000")
        check(st == 200 and r["version"] == 1 and r["idempotent"] is True,
              "oldest ticket replays v1 after slimming", (st, r))
        st, r, _ = cli.upload_bson(encode_document([("_id", "x")]), "ret-000")
        check(st == 409 and r.get("original_version") == 1,
              "slimmed receipt still conflicts on a different body", (st, r))

        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200, "second compaction drains", (st, comp))
        st = cli.stats()
        budget = int(st["live_bytes"] * 1.2 + 2 * 1024 * 1024)
        check(st["volume_bytes"] <= budget,
              "volume within budget after second compaction",
              {"vol": st["volume_bytes"], "budget": budget})
        st, _d, _ = cli.export(version=65)
        check(st == 409, "version below new boundary -> 409", st)
        st, _d, _ = cli.export(version=70)
        check(st == 200, "version at the new boundary exportable", st)
    finally:
        stop_inproc(store, httpd)


def phase_truncation_fallback(tmp: Path) -> None:
    section("12. truncated newest compact file -> fallback recovery on restart")
    data_dir = tmp / "store-trunc"
    port = free_port()
    proc, log = start_subproc(data_dir, port)
    cli = Client(port)
    try:
        cli.upload_bson(encode_document([("_id", "A"), ("v", Int32(1))]), "tr-a")
        cli.upload_bson(encode_document([("_id", "B"), ("v", Int64(2))]), "tr-b")
        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200 and comp["compaction_result"]["generation"] == 1,
              "compact gen1", (st, comp))
        cli.upload_bson(encode_document([("_id", "C"), ("v", Int32(3))]), "tr-c")
        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200 and comp["compaction_result"]["generation"] == 2,
              "compact gen2", (st, comp))
        cli.upload_bson(encode_document([("_id", "D"), ("v", Int64(4))]), "tr-d")
        st0 = cli.stats()
        check(st0["version"] == 4 and st0["documents"] == 4,
              "pre-kill state", st0)
        kill_hard(proc)
        log.close()

        newest = data_dir / "compact" / "c0000000002.bson"
        check(newest.is_file(), "gen2 compact file present on disk")
        size = newest.stat().st_size
        with open(newest, "r+b") as fh:
            fh.truncate(size // 2)

        proc, log = start_subproc(data_dir, port)
        cli = Client(port)
        st = cli.stats()
        check(st["version"] == 4 and st["documents"] == 4,
              "restart recovers all confirmed data via fallback", st)
        check(st["compaction"]["generation"] == 1,
              "fell back to the previous valid generation", st["compaction"])
        ok = True
        for _id, expect in (("A", 1), ("B", 2), ("C", 3), ("D", 4)):
            status, data, _ = cli.raw("GET", f"/api/v1/documents/{_id}")
            if status != 200 or int(decode_document(data)["v"]) != expect:
                ok = False
        check(ok, "all documents byte-intact after fallback")
        st, r, _ = cli.upload_bson(
            encode_document([("_id", "E"), ("v", Int32(5))]), "tr-e")
        check(st == 200 and r["version"] == 5,
              "version counter continues after fallback", (st, r))
        st, rec, _ = cli.json_call("GET", "/api/v1/receipts/tr-c")
        check(st == 200 and rec["receipt"]["version"] == 3,
              "historical receipt survives the fallback restart", (st, rec))
        st, r, _ = cli.upload_bson(
            encode_document([("_id", "C"), ("v", Int32(3))]), "tr-c")
        check(st == 200 and r["version"] == 3 and r["idempotent"] is True,
              "same ticket + same body replays original version", (st, r))
        st, r, _ = cli.upload_bson(
            encode_document([("_id", "C"), ("v", Int32(33))]), "tr-c")
        check(st == 409 and r.get("original_version") == 3,
              "same ticket + different body -> 409", (st, r))
        ok = True
        for v in range(2, 6):
            status, _data, _ = cli.export(version=v)
            if status != 200:
                ok = False
        check(ok, "exports at/above the fallback boundary all work")
        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200 and comp["compaction_result"]["generation"] == 2,
              "compaction after fallback republishes the freed generation",
              (st, comp))
        st = cli.stats()
        check(st["disk_budget"]["within_budget"] is True,
              "within disk budget after fallback compaction",
              st["disk_budget"])
        log.flush()
        log_text = (data_dir / "server.log").read_text(errors="replace")
        check("Traceback (most recent call last)" not in log_text,
              "no tracebacks in server log during fallback recovery")
    finally:
        kill_hard(proc)
        log.close()


def phase_concurrent_zero_5xx(tmp: Path) -> None:
    section("13. read/write/delete/export storm with compaction: zero 5xx")
    data_dir = tmp / "store-storm"
    store, httpd, cli = start_inproc(str(data_dir), compact_every=5)
    errors: list[str] = []
    err_lock = threading.Lock()
    stop = threading.Event()
    counts = {"w": 0, "d": 0, "r": 0, "e": 0, "c": 0}

    def note(msg: str) -> None:
        with err_lock:
            if len(errors) < 20:
                errors.append(msg)

    def raw(method: str, path: str, body: bytes | None = None,
            headers: dict[str, str] | None = None) -> tuple[int, bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", cli.port, timeout=30)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            return resp.status, resp.read()
        except Exception as exc:  # noqa: BLE001
            return -1, str(exc).encode()
        finally:
            conn.close()

    def writer(tid: int) -> None:
        i = 0
        while not stop.is_set():
            i += 1
            doc = encode_document([
                ("_id", f"s-{(i + tid) % 12:03d}"), ("seq", Int64(i)),
                ("blob", Binary(bytes([(i + tid) & 0xFF]) * 512, 0x00)),
                ("obj", [("a", "A"), ("b", [("x", Int32(1))]), ("c", "C")]),
            ])
            st, data = raw("POST", "/api/v1/bson", doc,
                           {"Content-Type": "application/bson",
                            "X-Request-Id": f"sw-{tid}-{i}"})
            if st >= 500 or st < 0:
                note(f"writer{tid}: HTTP {st} {data[:120]!r}")
            else:
                counts["w"] += 1

    def deleter(tid: int) -> None:
        i = 0
        paths = ("obj.a", "obj.b.x", "obj.c", "obj")
        while not stop.is_set():
            i += 1
            body = json.dumps({"operations": [
                {"_id": f"s-{(i * 3 + tid) % 12:03d}",
                 "path": paths[i % len(paths)]},
            ]}).encode()
            st, data = raw("POST", "/api/v1/delete", body,
                           {"Content-Type": "application/json",
                            "X-Request-Id": f"sd-{tid}-{i}"})
            if st >= 500 or st < 0:  # 400/404 are legitimate outcomes
                note(f"deleter{tid}: HTTP {st} {data[:120]!r}")
            else:
                counts["d"] += 1

    def reader(tid: int) -> None:
        i = 0
        while not stop.is_set():
            i += 1
            st, data = raw("GET", f"/api/v1/documents/s-{(i + tid) % 12:03d}")
            if st >= 500 or st < 0:
                note(f"reader{tid}: HTTP {st} {data[:120]!r}")
            else:
                counts["r"] += 1
            st, data = raw("GET", "/api/v1/stats")
            if st >= 500 or st < 0:
                note(f"reader{tid} stats: HTTP {st} {data[:120]!r}")

    def exporter(tid: int) -> None:
        i = 0
        while not stop.is_set():
            i += 1
            st, data = raw("GET", "/api/v1/export")
            if st >= 500 or st < 0:
                note(f"exporter{tid}: HTTP {st} {data[:120]!r}")
            elif st == 200:
                counts["e"] += 1

    def compactor() -> None:
        i = 0
        while not stop.is_set():
            i += 1
            path = "/api/v1/compact" if i % 2 else "/api/v1/compact?async=1"
            st, data = raw("POST", path, b"{}",
                           {"Content-Type": "application/json"})
            if st >= 500 or st < 0:
                note(f"compactor: HTTP {st} {data[:120]!r}")
            else:
                counts["c"] += 1
            time.sleep(0.05)

    try:
        for i in range(12):
            st, r, _ = cli.upload_bson(encode_document([
                ("_id", f"s-{i:03d}"), ("seq", Int64(0)),
                ("obj", [("a", "A"), ("b", [("x", Int32(1))]), ("c", "C")]),
            ]), f"storm-seed-{i}")
            assert st == 200, (st, r)

        threads = []
        for t in range(3):
            threads.append(threading.Thread(target=writer, args=(t,),
                                            daemon=True))
        for t in range(2):
            threads.append(threading.Thread(target=deleter, args=(t,),
                                            daemon=True))
        for t in range(3):
            threads.append(threading.Thread(target=reader, args=(t,),
                                            daemon=True))
        threads.append(threading.Thread(target=exporter, args=(0,),
                                        daemon=True))
        threads.append(threading.Thread(target=compactor, daemon=True))
        for t in threads:
            t.start()

        # Two slow exports must drain completely during the storm.
        slow_results: list[str] = []
        for s in range(2):
            slow = SlowExport(cli.port, chunk=8192, delay=0.01)
            slow.start()
            slow.join(timeout=60)
            if slow.is_alive() or slow.error is not None:
                slow_results.append(f"slow{s}: {slow.error}")
            else:
                exp_path = tmp / f"storm-slow-{s}.bson"
                exp_path.write_bytes(bytes(slow.body))
                try:
                    validate_stream(str(exp_path),
                                    max_doc_bytes=config.MAX_DOC_BYTES,
                                    max_depth=config.MAX_DEPTH)
                    slow_results.append("ok")
                except BSONError as exc:
                    slow_results.append(f"slow{s} corrupt: {exc}")

        time.sleep(2.0)
        stop.set()
        for t in threads:
            t.join(timeout=15)

        check(not errors, "zero 5xx/connection errors across the storm",
              errors[:5])
        check(all(r == "ok" for r in slow_results),
              "slow exports drained complete and valid", slow_results)
        check(counts["w"] > 5 and counts["d"] > 5 and counts["r"] > 5
              and counts["c"] >= 1,
              "storm actually exercised all operations", counts)

        st, comp, _ = cli.json_call("POST", "/api/v1/compact", {})
        check(st == 200, "final compaction after the storm", (st, comp))
        st = cli.stats()
        check(st["disk_budget"]["within_budget"] is True,
              "within disk budget after the storm drains",
              st["disk_budget"])
    finally:
        stop.set()
        stop_inproc(store, httpd)


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="bson-selftest-"))
    print(f"selftest workdir: {tmp}")
    print(f"repo root: {REPO_ROOT}")
    try:
        phase_functional(tmp)
        phase_malformed(tmp)
        phase_batch_and_delete(tmp)
        phase_roundtrip(tmp)
        phase_concurrency_compaction(tmp)
        phase_disk_garbage(tmp)
        phase_restart_durability(tmp)
        phase_memory(tmp)
        phase_aliases_samples(tmp)
        phase_delete_accumulation(tmp)
        phase_export_retention_metadata(tmp)
        phase_truncation_fallback(tmp)
        phase_concurrent_zero_5xx(tmp)
    except Exception:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        FAILURES.append("uncaught exception in test phase")

    print("\n" + "#" * 70)
    print(f"CHECKS: {CHECKS}  FAILURES: {len(FAILURES)}")
    if FAILURES:
        print("Failed checks:")
        for f in FAILURES:
            print("  -", f)
        return 1
    print("ALL SELF-TESTS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
