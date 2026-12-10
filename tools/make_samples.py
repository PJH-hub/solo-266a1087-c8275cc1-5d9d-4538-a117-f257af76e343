#!/usr/bin/env python3
"""Generate the bundled nested + malformed BSON 1.1 samples.

Run from the repository root::

    python3 -I tools/make_samples.py

The generator uses the project's own codec, so ``samples/MANIFEST.json``
records the *actual* error code / byte offset the server will return for
each malformed file (and the document layout of the valid ones).
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from bsonarchive.bson import (  # noqa: E402
    BSONError, Binary, Int32, Int64, encode_document, validate_stream,
)
from bsonarchive import config  # noqa: E402

SAMPLES = REPO_ROOT / "samples"
MAL = SAMPLES / "malformed"


def raw_doc(body: bytes) -> bytes:
    """Wrap element-body (including the trailing 0x00) in a BSON length prefix."""
    return struct.pack("<i", 4 + len(body)) + body


def write_file(rel: str, data: bytes) -> Path:
    path = SAMPLES / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def build_nested_valid() -> bytes:
    doc1 = encode_document([
        ("_id", "root-001"),
        ("name", "嵌套归档示例"),
        ("description", "BSON 1.1 原始字节归档：保留 int32/int64 位宽、"
                        "二进制子类型、键序与原字节"),
        ("count_i32", Int32(1_234_567_890)),
        ("big_i64", Int64(9_000_000_000)),
        ("small_width64", Int64(42)),
        ("zero_i32", Int32(0)),
        ("active", True),
        ("inactive", False),
        ("payload", Binary(bytes(range(256)), 0x00)),
        ("uuid", Binary(bytes.fromhex("0102030405060708090a0b0c0d0e0f10"),
                        0x04)),
        ("md5", Binary(hashlib.md5(b"bson-archive").digest(), 0x05)),
        ("meta", [
            ("source", "bson-1.1-backup"),
            ("exported_by", "make_samples.py"),
            ("level1", [
                ("tag", "deep-nesting"),
                ("level2", [
                    ("value", Int64(-7)),
                    ("level3", [
                        ("ok", True),
                        ("note", "最深层子文档"),
                        ("ratio", Int32(-1)),
                    ]),
                ]),
            ]),
        ]),
        ("unicode", "你好，世界！🎉 éèê"),
    ])

    rng = uuid.UUID("12345678-1234-5678-1234-567812345678")
    doc2 = encode_document([
        ("_id", "root-002"),
        ("blob", Binary(bytes((i * 7 + 3) & 0xFF for i in range(512)),
                        0x80)),
        ("uuid2", Binary(rng.bytes, 0x04)),
        ("meta", [
            ("a", Int32(-1)),
            ("b", Int64(-9_000_000_000)),
            ("flag", False),
            ("nested", [("k", "v"), ("n", Int64(10**18))]),
        ]),
        ("checksum", Binary(hashlib.sha256(b"root-002").digest(), 0x05)),
    ])

    doc3 = encode_document([
        ("_id", "root-003"),
        ("note", "第三篇：仅字符串、布尔与 32 位整数"),
        ("ready", True),
        ("attempts", Int32(3)),
    ])
    return doc1 + doc2 + doc3


def deep_chain(wraps: int, with_id: bool = True) -> bytes:
    """Build a document with ``wraps`` levels of nested ``n`` documents.

    The outermost document is the stream top level (depth 0); the leaf
    ends up at depth ``wraps``.  An ordered non-empty string ``_id`` is
    prepended to the outermost document when requested.
    """
    chain = encode_document([("x", Int32(1)), ("leaf", "end")])
    for _ in range(wraps):
        body = b"\x03n\x00" + chain + b"\x00"
        chain = raw_doc(body)
    if with_id:
        id_value = b"deep-chain\x00"
        id_elem = (b"\x02_id\x00" + struct.pack("<i", len(id_value))
                   + id_value)
        elements = chain[4:-1]  # strip length prefix and final 0x00
        chain = raw_doc(id_elem + elements + b"\x00")
    return chain


def build_malformed() -> dict[str, bytes]:
    files: dict[str, bytes] = {}

    files["empty.bson"] = b""

    # Unsupported type 0x01 double.
    files["bad_type_double.bson"] = raw_doc(
        b"\x01x\x00" + struct.pack("<d", 1.5) + b"\x00")

    # Boolean byte outside {0x00, 0x01}.
    files["bad_bool_value.bson"] = raw_doc(
        b"\x08ok\x00\x02" + b"\x00")

    # Invalid UTF-8 inside a string value (0xFF 0xFE).
    files["bad_utf8_string.bson"] = raw_doc(
        b"\x02s\x00" + struct.pack("<i", 3) + b"\xff\xfe\x00" + b"\x00")

    # Invalid UTF-8 in a field key.
    files["bad_utf8_key.bson"] = raw_doc(
        b"\x02" + b"\xff\xfe\x00"
        + struct.pack("<i", 2) + b"a\x00" + b"\x00")

    # Length prefix declares a 5-byte empty document, but the file ends
    # after the 4-byte prefix: the 0x00 terminator is missing.
    files["missing_terminator.bson"] = struct.pack("<i", 5)

    # Duplicate key at the same (top) level.
    files["duplicate_key.bson"] = encode_document([
        ("a", "first"), ("b", Int32(1)), ("a", "second"),
    ])

    # No top-level _id at all.
    files["missing_id.bson"] = encode_document([
        ("x", Int32(1)), ("y", "no-id"), ("z", True),
    ])

    # _id is an empty string.
    files["empty_id.bson"] = encode_document([("_id", ""), ("x", Int32(1))])

    # _id has a non-string type (int32).
    files["bad_id_type.bson"] = encode_document([("_id", Int32(42))])

    # Declared length 30; string header claims 10 bytes but only 3 arrive.
    files["truncated_value.bson"] = (
        struct.pack("<i", 30)
        + b"\x02s\x00" + struct.pack("<i", 10) + b"abc"
    )

    # Declared length far above the configured single-document limit,
    # with no body at all -> rejected at the length prefix offset (0).
    files["document_too_large.bson"] = struct.pack(
        "<i", config.MAX_DOC_BYTES + 1)

    # Document length below the 5-byte minimum.
    files["bad_length.bson"] = struct.pack("<i", 3) + b"\x00\x00\x00"

    # Nesting beyond the configured depth limit.
    files["too_deep.bson"] = deep_chain(config.MAX_DEPTH + 1)

    # Stream whose second document is malformed (offset is stream-relative).
    good_first = encode_document([("_id", "first-doc"), ("v", Int32(1))])
    dup_second = encode_document([("k", "1"), ("k", "2")])
    files["second_doc_bad.bson"] = good_first + dup_second

    return files


def main() -> int:
    SAMPLES.mkdir(parents=True, exist_ok=True)
    MAL.mkdir(parents=True, exist_ok=True)

    manifest: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"),
        "bson_spec": config.BSON_SPEC,
        "generator": "tools/make_samples.py",
        "limits": {
            "max_doc_bytes": config.MAX_DOC_BYTES,
            "max_depth": config.MAX_DEPTH,
        },
        "allowed_types": ["string(0x02)", "document(0x03)", "binary(0x05)",
                           "boolean(0x08)", "int32(0x10)", "int64(0x12)"],
        "valid": [],
        "malformed": [],
    }

    nested = build_nested_valid()
    p = write_file("nested_valid.bson", nested)
    records = validate_stream(str(p),
                               max_doc_bytes=config.MAX_DOC_BYTES,
                               max_depth=config.MAX_DEPTH)
    manifest["valid"].append({
        "file": "nested_valid.bson",
        "bytes": len(nested),
        "documents": len(records),
        "ids": [r.id for r in records],
        "offsets": [r.offset for r in records],
    })
    print(f"wrote {p.relative_to(REPO_ROOT)}: {len(nested)} bytes, "
          f"{len(records)} docs -> {[r.id for r in records]}")

    deep_ok = deep_chain(config.MAX_DEPTH)
    p = write_file("deep_at_limit.bson", deep_ok)
    records = validate_stream(str(p),
                               max_doc_bytes=config.MAX_DOC_BYTES,
                               max_depth=config.MAX_DEPTH)
    manifest["valid"].append({
        "file": "deep_at_limit.bson",
        "bytes": len(deep_ok),
        "documents": len(records),
        "ids": [r.id for r in records],
        "note": f"nesting at exactly max_depth={config.MAX_DEPTH} accepted",
    })
    print(f"wrote {p.relative_to(REPO_ROOT)}: {len(deep_ok)} bytes")

    for rel, data in sorted(build_malformed().items()):
        path = write_file(f"malformed/{rel}", data)
        entry: dict[str, Any] = {
            "file": f"malformed/{rel}", "bytes": len(data),
        }
        try:
            recs = validate_stream(str(path),
                                   max_doc_bytes=config.MAX_DOC_BYTES,
                                   max_depth=config.MAX_DEPTH)
            entry["actual"] = {"ok": True, "documents": len(recs),
                               "ids": [r.id for r in recs]}
            print(f"  {rel}: UNEXPECTEDLY VALID ({len(recs)} docs)")
        except BSONError as exc:
            entry["actual"] = {
                "ok": False, "code": exc.code, "reason": exc.reason,
                "offset": exc.offset,
            }
            entry["expected_code"] = exc.code
            print(f"  {rel}: {exc.code} offset={exc.offset} "
                  f"-- {exc.reason[:80]}")
        manifest["malformed"].append(entry)

    manifest_path = SAMPLES / "MANIFEST.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8")
    print(f"wrote {manifest_path.relative_to(REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
