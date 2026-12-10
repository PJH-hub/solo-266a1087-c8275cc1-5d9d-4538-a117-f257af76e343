"""BSON 1.1 wire-format codec for the persistent .bson archive.

This module is deliberately dependency-free and streaming oriented:

* :func:`validate_stream` walks a concatenation of BSON documents from a
  file object using fixed-size reads.  It never allocates according to a
  declared length: every length prefix is checked against the enclosing
  document bounds and the configured single-document limit *before* the
  corresponding bytes are read.
* :func:`delete_dot_path` performs a byte-splicing field removal.  Retained
  elements keep their original type bytes, key order and raw value bytes;
  only the removed element span and the affected length prefixes change.
* :class:`BSONWriter` / helper wrappers produce the restricted type set used
  by the archive (strings, embedded documents, binary, booleans and 32/64
  bit integers).

All validation failures raise :class:`BSONError` carrying a machine readable
``code`` and a zero-based byte ``offset`` into the request stream.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Any, BinaryIO, Iterator

# BSON element type codes supported by this archive (the allow-list from the
# task specification).  Everything else is rejected as a bad type.
T_DOUBLE = 0x01
T_STRING = 0x02
T_DOCUMENT = 0x03
T_ARRAY = 0x04
T_BINARY = 0x05
T_OBJECT_ID = 0x07
T_BOOLEAN = 0x08
T_DATETIME = 0x09
T_NULL = 0x0A
T_REGEX = 0x0B
T_DB_POINTER = 0x0C
T_JS = 0x0D
T_SYMBOL = 0x0E
T_JS_SCOPE = 0x0F
T_INT32 = 0x10
T_TIMESTAMP = 0x11
T_INT64 = 0x12
T_DECIMAL128 = 0x13

SUPPORTED_TYPES = frozenset(
    {T_STRING, T_DOCUMENT, T_BINARY, T_BOOLEAN, T_INT32, T_INT64}
)

TYPE_NAMES = {
    T_DOUBLE: "double",
    T_STRING: "string",
    T_DOCUMENT: "embedded document",
    T_ARRAY: "array",
    T_BINARY: "binary",
    T_OBJECT_ID: "objectId",
    T_BOOLEAN: "boolean",
    T_DATETIME: "datetime",
    T_NULL: "null",
    T_REGEX: "regex",
    T_DB_POINTER: "dbPointer",
    T_JS: "javascript",
    T_SYMBOL: "symbol",
    T_JS_SCOPE: "javascriptWithScope",
    T_INT32: "int32",
    T_TIMESTAMP: "timestamp",
    T_INT64: "int64",
    T_DECIMAL128: "decimal128",
}

# Error codes (stable contract for HTTP clients / test suites).
ERR_EMPTY_STREAM = "empty_stream"
ERR_BAD_TYPE = "unsupported_type"
ERR_BAD_BOOL = "bad_boolean"
ERR_BAD_UTF8 = "bad_utf8"
ERR_MISSING_TERMINATOR = "missing_terminator"
ERR_DUPLICATE_KEY = "duplicate_key"
ERR_MISSING_ID = "missing_id"
ERR_EMPTY_ID = "empty_id"
ERR_BAD_ID_TYPE = "bad_id_type"
ERR_TRUNCATED = "truncated"
ERR_DOC_TOO_LARGE = "document_too_large"
ERR_DEPTH_EXCEEDED = "depth_exceeded"
ERR_BAD_LENGTH = "bad_document_length"
ERR_BAD_STRING_LENGTH = "bad_string_length"
ERR_LENGTH_MISMATCH = "length_mismatch"
ERR_PATH = "bad_dot_path"
ERR_PATH_MISSING = "field_not_found"
ERR_PATH_NOT_DOC = "path_segment_not_document"
ERR_FORBIDDEN_ID = "forbidden_top_level_id_delete"


class BSONError(ValueError):
    """A BSON validation / editing error with a stream offset."""

    def __init__(self, reason: str, *, offset: int | None = None,
                 code: str = ERR_TRUNCATED, **extra: Any) -> None:
        super().__init__(reason)
        self.reason = reason
        self.offset = offset
        self.code = code
        self.extra = extra

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {"code": self.code, "reason": self.reason}
        if self.offset is not None:
            d["offset"] = self.offset
        d.update(self.extra)
        return d


class PathError(BSONError):
    """A dot-path deletion problem (offset refers to the document bytes)."""


@dataclass(frozen=True)
class DocRecord:
    """Boundary and ``_id`` of one document inside a stream/spool file."""

    id: str
    offset: int
    length: int


class Reader:
    """Small buffered binary reader with a absolute position counter.

    Reads are served through a tiny buffer so callers can request exact
    structural sizes without the parser ever allocating a whole declared
    document up front.
    """

    __slots__ = ("fh", "pos", "_buf", "_read_chunk")

    def __init__(self, fh: BinaryIO, read_chunk: int = 65536) -> None:
        self.fh = fh
        self.pos = 0
        self._buf = b""
        self._read_chunk = read_chunk

    def read(self, n: int) -> bytes:
        """Return up to ``n`` bytes (exact ``n`` unless EOF)."""
        if n <= 0:
            return b""
        out = bytearray()
        remaining = n
        while remaining > 0:
            if not self._buf:
                chunk = self.fh.read(min(self._read_chunk, remaining))
                if not chunk:
                    break
                self._buf = bytes(chunk)
            take = min(remaining, len(self._buf))
            out.extend(self._buf[:take])
            self._buf = self._buf[take:]
            self.pos += take
            remaining -= take
        return bytes(out)

    def unread(self, data: bytes) -> None:
        """Push bytes back so the next read returns them first."""
        if data:
            self._buf = data + self._buf
            self.pos -= len(data)

    def read_exact(self, n: int, *, code: str = ERR_TRUNCATED) -> bytes:
        data = self.read(n)
        if len(data) != n:
            raise BSONError(
                f"truncated BSON: needed {n} bytes at offset {self.pos}, "
                f"only {len(data)} available",
                offset=self.pos, code=code,
            )
        return data

    def u8(self) -> int:
        data = self.read(1)
        if not data:
            raise BSONError("unexpected end of BSON stream",
                            offset=self.pos, code=ERR_TRUNCATED)
        return data[0]

    def i32(self) -> int:
        return struct.unpack("<i", self.read_exact(4))[0]

    def i64(self) -> int:
        return struct.unpack("<q", self.read_exact(8))[0]


def _decode_utf8(raw: bytes, offset: int, what: str) -> str:
    try:
        return raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise BSONError(
            f"invalid UTF-8 in {what} at byte offset {offset + exc.start}: "
            f"{exc.reason}",
            offset=offset + exc.start, code=ERR_BAD_UTF8,
        ) from exc


def _read_cstring(r: Reader, doc_end: int, *, context: str) -> bytes:
    out = bytearray()
    while True:
        if r.pos >= doc_end:
            raise BSONError(
                f"unterminated C-string ({context}); missing 0x00",
                offset=doc_end, code=ERR_MISSING_TERMINATOR,
            )
        b = r.u8()
        if b == 0:
            return bytes(out)
        out.append(b)


def _parse_value(r: Reader, t: int, doc_end: int, depth: int,
                  max_doc_bytes: int, max_depth: int,
                  value_type_pos: int) -> Any:
    """Parse (and fully consume) one element value.

    ``doc_end`` is the absolute offset one past the end of the enclosing
    document; every length-prefixed value is bounds-checked against it.
    """
    if t == T_STRING:
        len_pos = r.pos
        slen = r.i32()
        if slen < 1:
            raise BSONError(
                f"invalid string length {slen} at offset {len_pos} "
                "(must include the trailing NUL and be >= 1)",
                offset=len_pos, code=ERR_BAD_STRING_LENGTH,
            )
        value_start = r.pos
        if value_start + slen > doc_end:
            raise BSONError(
                f"string length {slen} at offset {len_pos} runs past the "
                "end of its document",
                offset=len_pos, code=ERR_TRUNCATED,
            )
        raw = r.read_exact(slen)
        if raw[-1] != 0:
            raise BSONError(
                "BSON string is missing its 0x00 terminator",
                offset=value_start + slen - 1,
                code=ERR_MISSING_TERMINATOR,
            )
        return _decode_utf8(raw[:-1], value_start, "string value")

    if t == T_BINARY:
        len_pos = r.pos
        blen = r.i32()
        if blen < 0:
            raise BSONError(f"negative binary length {blen}",
                            offset=len_pos, code=ERR_BAD_LENGTH)
        subtype_pos = r.pos
        subtype = r.u8()
        data_start = r.pos
        if data_start + blen > doc_end:
            raise BSONError(
                f"binary length {blen} at offset {len_pos} runs past the "
                "end of its document",
                offset=len_pos, code=ERR_TRUNCATED,
            )
        r.read_exact(blen)
        return ("binary", subtype)

    if t == T_BOOLEAN:
        byte_pos = r.pos
        value = r.u8()
        if value not in (0x00, 0x01):
            raise BSONError(
                f"invalid boolean byte 0x{value:02x} at offset {byte_pos} "
                "(only 0x00/0x01 are valid)",
                offset=byte_pos, code=ERR_BAD_BOOL, boolean_byte=value,
            )
        return bool(value)

    if t == T_INT32:
        r.read_exact(4)
        return None

    if t == T_INT64:
        r.read_exact(8)
        return None

    if t == T_DOCUMENT:
        return parse_document(
            r, depth=depth + 1, max_doc_bytes=max_doc_bytes,
            max_depth=max_depth, parent_end=doc_end,
        )

    # Unsupported type -- handled by caller's allow-list, kept as a guard.
    raise BSONError(
        f"unsupported BSON element type 0x{t:02x} "
        f"({TYPE_NAMES.get(t, 'unknown')}) at offset {value_type_pos}",
        offset=value_type_pos, code=ERR_BAD_TYPE, type_code=t,
        type_name=TYPE_NAMES.get(t, "unknown"),
    )


def parse_document(r: Reader, *, depth: int, max_doc_bytes: int,
                   max_depth: int, parent_end: int | None = None,
                   is_top: bool = False) -> str | None:
    """Parse one BSON document at the reader's current position.

    Returns the decoded top-level ``_id`` string when the document has a
    compliant string ``_id`` (the stream validator enforces presence).
    """
    doc_start = r.pos
    len_pos = doc_start
    len_raw = r.read_exact(4)
    doc_len = struct.unpack("<i", len_raw)[0]

    if doc_len < 5:
        raise BSONError(
            f"invalid BSON document length {doc_len} at offset {len_pos} "
            "(minimum valid length is 5)",
            offset=len_pos, code=ERR_BAD_LENGTH,
        )

    doc_end = doc_start + doc_len

    if is_top and doc_len > max_doc_bytes:
        raise BSONError(
            f"document length {doc_len} ({doc_len} bytes) exceeds the "
            f"single-document limit {max_doc_bytes} bytes",
            offset=len_pos, code=ERR_DOC_TOO_LARGE,
            declared_length=doc_len, max_doc_bytes=max_doc_bytes,
        )

    if parent_end is not None and doc_end > parent_end:
        raise BSONError(
            "nested document declared length runs past its parent document",
            offset=len_pos, code=ERR_TRUNCATED,
            declared_length=doc_len,
        )

    if depth > max_depth:
        raise BSONError(
            f"document nesting depth {depth} exceeds the depth limit "
            f"{max_depth}",
            offset=len_pos, code=ERR_DEPTH_EXCEEDED,
            depth=depth, max_depth=max_depth,
        )

    seen_keys: set[str] = set()
    top_id: str | None = None

    while r.pos < doc_end:
        type_pos = r.pos
        type_byte = r.read(1)
        if not type_byte:
            # No byte at the expected terminator / element position.
            raise BSONError(
                "missing 0x00 document terminator (stream ended before the "
                "declared document length was consumed)",
                offset=min(r.pos, doc_end - 1),
                code=ERR_MISSING_TERMINATOR,
            )
        t = type_byte[0]

        if t == 0x00:
            # Document terminator; it must be exactly the last byte.
            if r.pos != doc_end:
                raise BSONError(
                    "bytes present after the 0x00 document terminator; "
                    "declared length does not match structure",
                    offset=doc_end, code=ERR_LENGTH_MISMATCH,
                )
            return top_id

        if t not in SUPPORTED_TYPES:
            raise BSONError(
                f"unsupported BSON element type 0x{t:02x} "
                f"({TYPE_NAMES.get(t, 'unknown')}) at offset {type_pos}; "
                f"allowed: string(0x02), document(0x03), binary(0x05), "
                f"boolean(0x08), int32(0x10), int64(0x12)",
                offset=type_pos, code=ERR_BAD_TYPE, type_code=t,
                type_name=TYPE_NAMES.get(t, "unknown"),
            )

        key_start = r.pos
        key_bytes = _read_cstring(r, doc_end, context="field key")
        key = _decode_utf8(key_bytes, key_start, "field key")

        if key in seen_keys:
            raise BSONError(
                f"duplicate BSON key {key!r} at the same document level "
                f"(second occurrence starts at offset {key_start})",
                offset=key_start, code=ERR_DUPLICATE_KEY, key=key,
            )
        seen_keys.add(key)

        value_type_pos = type_pos
        if depth == 0 and key == "_id":
            if t != T_STRING:
                raise BSONError(
                    f"top-level _id must be a BSON string, but found type "
                    f"0x{t:02x} ({TYPE_NAMES.get(t, 'unknown')}) at offset "
                    f"{type_pos}",
                    offset=type_pos, code=ERR_BAD_ID_TYPE,
                    type_code=t,
                )
            id_len_pos = r.pos
            id_len = r.i32()
            if id_len < 1:
                raise BSONError(
                    f"invalid _id string length {id_len}",
                    offset=id_len_pos, code=ERR_BAD_STRING_LENGTH,
                )
            id_value_start = r.pos
            if id_value_start + id_len > doc_end:
                raise BSONError("_id string runs past document end",
                                offset=id_len_pos, code=ERR_TRUNCATED)
            id_raw = r.read_exact(id_len)
            if id_raw[-1] != 0:
                raise BSONError("_id string missing 0x00 terminator",
                                offset=id_value_start + id_len - 1,
                                code=ERR_MISSING_TERMINATOR)
            top_id = _decode_utf8(id_raw[:-1], id_value_start, "_id value")
            if top_id == "":
                raise BSONError(
                    "top-level _id must be a non-empty string",
                    offset=id_value_start, code=ERR_EMPTY_ID,
                )
        else:
            _parse_value(
                r, t, doc_end, depth, max_doc_bytes, max_depth,
                value_type_pos,
            )

    # Reached doc_end without reading the terminator byte.
    raise BSONError(
        "missing 0x00 document terminator at the end of the declared "
        "document region",
        offset=doc_end - 1, code=ERR_MISSING_TERMINATOR,
    )


def validate_stream(path: str, *, max_doc_bytes: int,
                    max_depth: int) -> list[DocRecord]:
    """Validate a concatenated BSON stream file.

    Returns one :class:`DocRecord` per document in stream order.  Raises
    :class:`BSONError` with an absolute offset into the file on any problem.
    """
    docs: list[DocRecord] = []
    with open(path, "rb") as fh:
        r = Reader(fh)
        while True:
            start = r.pos
            head = r.read(4)
            if len(head) == 0:
                break
            if len(head) < 4:
                raise BSONError(
                    "truncated document length prefix (need 4 bytes)",
                    offset=start, code=ERR_TRUNCATED,
                )
            r.unread(head)
            doc_id = parse_document(
                r, depth=0, max_doc_bytes=max_doc_bytes,
                max_depth=max_depth, is_top=True,
            )
            doc_len = struct.unpack_from("<i", head, 0)[0]
            if doc_id is None:
                raise BSONError(
                    f"document at offset {start} is missing a top-level "
                    "non-empty string _id",
                    offset=start, code=ERR_MISSING_ID,
                )
            docs.append(DocRecord(id=doc_id, offset=start, length=doc_len))

    if not docs:
        raise BSONError(
            "empty BSON stream: expected at least one BSON document",
            offset=0, code=ERR_EMPTY_STREAM,
        )
    return docs


# ---------------------------------------------------------------------------
# Byte-preserving dot-path deletion
# ---------------------------------------------------------------------------

def _value_end(doc: bytes, t: int, pos: int, end: int) -> int:
    """Return the offset just past the element value starting at ``pos``."""
    if t == T_STRING:
        if pos + 4 > end:
            raise PathError("truncated string length", offset=pos,
                            code=ERR_TRUNCATED)
        slen = struct.unpack_from("<i", doc, pos)[0]
        if slen < 1 or pos + 4 + slen > end:
            raise PathError("invalid string length while deleting field",
                            offset=pos, code=ERR_BAD_STRING_LENGTH)
        return pos + 4 + slen
    if t == T_BINARY:
        if pos + 5 > end:
            raise PathError("truncated binary header", offset=pos,
                            code=ERR_TRUNCATED)
        blen = struct.unpack_from("<i", doc, pos)[0]
        if blen < 0 or pos + 5 + blen > end:
            raise PathError("invalid binary length while deleting field",
                            offset=pos, code=ERR_TRUNCATED)
        return pos + 5 + blen
    if t == T_BOOLEAN:
        return pos + 1
    if t == T_INT32:
        return pos + 4
    if t == T_INT64:
        return pos + 8
    if t == T_DOCUMENT:
        if pos + 4 > end:
            raise PathError("truncated nested document length", offset=pos,
                            code=ERR_TRUNCATED)
        dlen = struct.unpack_from("<i", doc, pos)[0]
        if dlen < 5 or pos + dlen > end:
            raise PathError("invalid nested document length", offset=pos,
                            code=ERR_BAD_LENGTH)
        return pos + dlen
    raise PathError(
        f"cannot edit element of unsupported type 0x{t:02x}",
        offset=pos, code=ERR_BAD_TYPE, type_code=t,
    )


def _iter_elements(doc: bytes) -> Iterator[tuple[str, int, int, int, int]]:
    """Yield ``(key, type_code, type_pos, value_start, value_end)``."""
    if len(doc) < 5:
        raise PathError("document shorter than the 5-byte minimum",
                        offset=0, code=ERR_BAD_LENGTH)
    doc_len = struct.unpack_from("<i", doc, 0)[0]
    if doc_len != len(doc) or doc_len < 5:
        raise PathError(
            f"document length prefix {doc_len} does not match {len(doc)} "
            "stored bytes", offset=0, code=ERR_BAD_LENGTH,
        )
    end = doc_len
    pos = 4
    while pos < end:
        type_pos = pos
        t = doc[pos]
        pos += 1
        if t == 0x00:
            if pos != end:
                raise PathError("bytes after document terminator",
                                offset=end, code=ERR_LENGTH_MISMATCH)
            return
        try:
            nul = doc.index(0, pos, end)
        except ValueError as exc:
            raise PathError("unterminated field key", offset=pos,
                            code=ERR_MISSING_TERMINATOR) from exc
        key = doc[pos:nul].decode("utf-8", errors="strict")
        pos = nul + 1
        value_start = pos
        value_end = _value_end(doc, t, pos, end)
        yield key, t, type_pos, value_start, value_end
        pos = value_end
    raise PathError("missing 0x00 document terminator", offset=end - 1,
                    code=ERR_MISSING_TERMINATOR)


def _delete_at_level(doc: bytes, parts: list[str], level: int) -> bytes:
    target = parts[level]
    doc_len = struct.unpack_from("<i", doc, 0)[0]
    match = None
    for key, t, type_pos, value_start, value_end in _iter_elements(doc):
        if key == target:
            match = (t, type_pos, value_start, value_end)
            break
    if match is None:
        raise PathError(
            f"dot-path field {'.'.join(parts)!r} not found: segment "
            f"{target!r} does not exist",
            offset=None, code=ERR_PATH_MISSING, path=".".join(parts),
            segment=target,
        )
    t, type_pos, value_start, value_end = match

    if level == len(parts) - 1:
        # Remove the whole element: type byte + key cstring + value.
        new_content = doc[4:type_pos] + doc[value_end:doc_len]
        new_len = 4 + len(new_content)
        return struct.pack("<i", new_len) + new_content

    # More segments: descend through an embedded document value.
    if t != T_DOCUMENT:
        raise PathError(
            f"dot-path segment {target!r} is not an embedded document "
            f"(type 0x{t:02x})",
            offset=value_start, code=ERR_PATH_NOT_DOC,
            path=".".join(parts), segment=target, type_code=t,
        )
    nested = doc[value_start:value_end]
    new_nested = _delete_at_level(nested, parts, level + 1)
    new_content = (
        doc[4:value_start] + new_nested + doc[value_end:doc_len]
    )
    new_len = 4 + len(new_content)
    return struct.pack("<i", new_len) + new_content


def split_dot_path(path: str) -> list[str]:
    if not isinstance(path, str) or not path:
        raise PathError("dot path must be a non-empty string",
                        code=ERR_PATH)
    parts = path.split(".")
    if any(p == "" for p in parts):
        raise PathError(
            f"invalid dot path {path!r}: empty segment (no leading, "
            "trailing or consecutive dots allowed)",
            code=ERR_PATH, path=path,
        )
    return parts


def delete_dot_path(doc: bytes, path: str) -> bytes:
    """Return a new BSON document with ``path`` removed.

    The top-level ``_id`` field can never be removed.  All other retained
    bytes are copied verbatim; lengths of the edited document and of every
    edited nested ancestor are recomputed.
    """
    parts = split_dot_path(path)
    if parts[0] == "_id" and len(parts) == 1:
        raise PathError(
            "deleting the top-level _id field is forbidden",
            code=ERR_FORBIDDEN_ID, path=path,
        )
    return _delete_at_level(doc, parts, 0)


# ---------------------------------------------------------------------------
# Minimal decoder / writer used by samples and self-tests
# ---------------------------------------------------------------------------

class Int32(int):
    """Marker: force BSON int32 encoding."""


class Int64(int):
    """Marker: force BSON int64 encoding."""


@dataclass(frozen=True)
class Binary:
    data: bytes
    subtype: int = 0x00


def _encode_element(key: str, value: Any) -> bytes:
    key_b = key.encode("utf-8")
    if b"\x00" in key_b:
        raise ValueError(f"BSON keys must not contain NUL: {key!r}")
    head = key_b + b"\x00"

    if isinstance(value, bool):  # must precede int
        return b"\x08" + head + (b"\x01" if value else b"\x00")
    if isinstance(value, Int32):
        v = int(value)
        if not -(1 << 31) <= v <= (1 << 31) - 1:
            raise ValueError("Int32 value out of range")
        return b"\x10" + head + struct.pack("<i", v)
    if isinstance(value, Int64):
        v = int(value)
        if not -(1 << 63) <= v <= (1 << 63) - 1:
            raise ValueError("Int64 value out of range")
        return b"\x12" + head + struct.pack("<q", v)
    if isinstance(value, int):
        if -(1 << 31) <= value <= (1 << 31) - 1:
            return b"\x10" + head + struct.pack("<i", value)
        if -(1 << 63) <= value <= (1 << 63) - 1:
            return b"\x12" + head + struct.pack("<q", value)
        raise ValueError("integer outside BSON int64 range")
    if isinstance(value, str):
        raw = value.encode("utf-8") + b"\x00"
        return b"\x02" + head + struct.pack("<i", len(raw)) + raw
    if isinstance(value, Binary):
        return (b"\x05" + head + struct.pack("<i", len(value.data))
                + bytes([value.subtype & 0xFF]) + value.data)
    if isinstance(value, bytes):
        return (b"\x05" + head + struct.pack("<i", len(value))
                + b"\x00" + value)
    if isinstance(value, dict):
        return b"\x03" + head + encode_document(value)
    if isinstance(value, list) and value and isinstance(value[0], tuple):
        # Ordered list of (key, value) pairs -> embedded document (key
        # order is preserved on the wire).
        return b"\x03" + head + encode_document(value)
    raise TypeError(f"unsupported BSON value type: {type(value)!r}")


def encode_document(fields: dict[str, Any] | list[tuple[str, Any]]) -> bytes:
    """Encode one BSON document from a dict / ordered field list."""
    if isinstance(fields, dict):
        items = list(fields.items())
    else:
        items = list(fields)
    body = bytearray()
    for key, value in items:
        body += _encode_element(key, value)
    body.append(0x00)
    return struct.pack("<i", 4 + len(body)) + bytes(body)


def encode_stream(docs: list[bytes]) -> bytes:
    return b"".join(docs)


def decode_document(doc: bytes) -> dict[str, Any]:
    """Decode a validated document to plain Python values (test helper).

    Binary values are returned as :class:`Binary`; int32/int64 are both
    Python ints but the original type code is preserved via ``RawInt``
    markers when width matters to the caller.
    """
    out: dict[str, Any] = {}
    for key, t, _type_pos, value_start, value_end in _iter_elements(doc):
        if t == T_STRING:
            slen = struct.unpack_from("<i", doc, value_start)[0]
            out[key] = doc[value_start + 4:value_start + 4 + slen - 1].decode(
                "utf-8")
        elif t == T_BINARY:
            blen = struct.unpack_from("<i", doc, value_start)[0]
            subtype = doc[value_start + 4]
            data = doc[value_start + 5:value_start + 5 + blen]
            out[key] = Binary(data, subtype)
        elif t == T_BOOLEAN:
            out[key] = bool(doc[value_start])
        elif t == T_INT32:
            out[key] = Int32(struct.unpack_from("<i", doc, value_start)[0])
        elif t == T_INT64:
            out[key] = Int64(struct.unpack_from("<q", doc, value_start)[0])
        elif t == T_DOCUMENT:
            out[key] = decode_document(doc[value_start:value_end])
        else:  # pragma: no cover - validator guarantees allow-list
            raise BSONError(f"cannot decode type 0x{t:02x}", code=ERR_BAD_TYPE)
    return out
