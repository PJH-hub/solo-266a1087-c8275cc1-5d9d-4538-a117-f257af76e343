"""Persistent, MVCC segment store for raw BSON documents.

Layout under ``DATA_DIR`` (a Docker named volume in production)::

    tmp/                 # staging spools / rewrite files (atomic rename)
    segments/vNNN.bson   # immutable per-version delta payloads
    compact/cGGG.bson    # immutable full-state compaction files
    meta/vNNN.json       # version commit record == idempotency receipt
    meta/cGGG.json       # compaction manifest

Design guarantees relevant to the task:

* Every acknowledged commit is fsynced (data file, manifest, directory)
  before the HTTP response is sent, so ``kill -9`` + restart keeps the
  acknowledged receipt and the version counter only moves forward.
* Exports acquire a :class:`Snapshot` that copies the current ``_id -> Loc``
  index and pins every immutable data file it references.  Concurrent writes
  append new versions and compaction switches the index to a new compact
  file; pinned files are never unlinked until the export drains.
* Compaction rewrites the live state into one compact file, switches the
  index atomically under the state lock, replays tail commits, then garbage
  collects unreferenced, unpinned files.  The new compact file is pinned
  until the index switch publishes it, and the whole GC scan runs under
  the state lock, so concurrent reads/exports never lose a file mid-read.
* Segments newer than the compaction boundary are retained while their
  versions remain exportable (``?version=N`` back to the boundary); commit
  manifests at or below the boundary are rewritten to slim idempotency
  receipts and obsolete compaction manifests are collected, so metadata
  stays bounded.  Once drained, on-disk bytes are ≈ ``live_bytes`` plus
  small JSON metadata (the 1.2× + 2 MiB budget).
* Recovery validates every compact generation against its manifest
  (contiguity, size, per-document length prefixes).  A truncated/corrupt
  newest generation is never bound: recovery falls back to the previous
  valid generation (retained by the GC while the disk budget allows) and
  replays the tail commit segments on top of it.
* Parsing / copying is streaming; the only per-document memory is bounded by
  ``max_doc_bytes`` and the rewrite path streams one document at a time.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import struct
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from .bson import BSONError, DocRecord, delete_dot_path


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def fsync_dir(path: str) -> None:
    """Fsync a directory so renames/creates are durable."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def fsync_file(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


@dataclass(frozen=True)
class Loc:
    """Pointer to one raw BSON document inside an immutable data file."""

    file: str  # path relative to DATA_DIR, e.g. segments/v0000000001.bson
    offset: int
    length: int


class StoreError(Exception):
    def __init__(self, status: int, code: str, reason: str, **extra: Any):
        super().__init__(reason)
        self.status = status
        self.code = code
        self.reason = reason
        self.extra = extra

    def to_dict(self) -> dict[str, Any]:
        d = {"ok": False, "error": self.code, "code": self.code,
             "reason": self.reason}
        d.update(self.extra)
        return d


class TicketConflict(StoreError):
    def __init__(self, manifest: dict[str, Any]):
        super().__init__(
            409, "request_id_conflict",
            f"request id {manifest.get('request_id')!r} was already committed "
            f"as version {manifest.get('version')} with a different payload",
            request_id=manifest.get("request_id"),
            original_version=manifest.get("version"),
        )
        self.manifest = manifest


class PinRegistry:
    """Reference counts of immutable data files held by snapshots."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._refs: dict[str, int] = {}
        self.snapshots = 0

    def acquire(self, files: set[str]) -> None:
        with self._lock:
            for f in files:
                self._refs[f] = self._refs.get(f, 0) + 1

    def release(self, files: set[str]) -> None:
        with self._lock:
            for f in files:
                n = self._refs.get(f, 0) - 1
                if n <= 0:
                    self._refs.pop(f, None)
                else:
                    self._refs[f] = n

    def pinned_files(self) -> set[str]:
        with self._lock:
            return {f for f, n in self._refs.items() if n > 0}

    def ref_count(self, f: str) -> int:
        with self._lock:
            return self._refs.get(f, 0)


class Snapshot:
    """An immutable point-in-time export view."""

    def __init__(self, version: int, items: list[tuple[str, Loc]],
                 pins: PinRegistry) -> None:
        self.version = version
        self.items = items  # sorted by _id
        self._pins = pins
        self._files: set[str] = {loc.file for _, loc in items}
        self._closed = False
        self.total_bytes = sum(loc.length for _, loc in items)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pins.release(self._files)
        with self._pins._lock:
            self._pins.snapshots = max(0, self._pins.snapshots - 1)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


_V_RE = re.compile(r"v(\d{10})\.json$")
_C_RE = re.compile(r"c(\d{10})\.json$")
_VDATA_RE = re.compile(r"v\d{10}\.bson$")
_CDATA_RE = re.compile(r"c\d{10}\.bson$")


class Store:
    def __init__(self, data_dir: str, *, max_doc_bytes: int, max_depth: int,
                 compact_every: int = 24) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.max_doc_bytes = max_doc_bytes
        self.max_depth = max_depth
        self.compact_every = max(1, compact_every)

        self.segments_dir = os.path.join(self.data_dir, "segments")
        self.compact_dir = os.path.join(self.data_dir, "compact")
        self.meta_dir = os.path.join(self.data_dir, "meta")
        self.tmp_dir = os.path.join(self.data_dir, "tmp")

        self.lock = threading.RLock()
        self._compact_lock = threading.Lock()
        self.pins = PinRegistry()

        # Logical state.
        self.idx: dict[str, Loc] = {}
        self.version = 0
        self.commits: dict[int, dict[str, Any]] = {}
        self.receipts: dict[str, dict[str, Any]] = {}

        # Newest compaction base (used for recovery / old-version replay).
        self.compact_gen = 0
        self.compact_version = 0
        self.compact_base: dict[str, Loc] = {}

        # Previous valid compaction generation, retained (disk budget
        # permitting) so that recovery can fall back to it when the newest
        # compact file is truncated/corrupt instead of binding bad data.
        self.prev_compact_gen = 0
        self.prev_compact_version = 0

        # Compaction observability.
        self.compact_active = False
        self.compact_runs = 0
        self.compact_last_started: str | None = None
        self.compact_last_finished: str | None = None
        self.compact_last_error: str | None = None
        self.compact_last_generation = 0
        self.compact_last_version = 0
        self.compact_last_live_bytes = 0

        self._vol_cache: tuple[float, int] | None = None
        self._vol_cache_lock = threading.Lock()

        self._maint_stop = threading.Event()
        self._compact_wake = threading.Event()
        self._maint_thread: threading.Thread | None = None

    # -- construction / recovery -----------------------------------------

    @classmethod
    def open(cls, data_dir: str, *, max_doc_bytes: int, max_depth: int,
             compact_every: int = 24) -> "Store":
        store = cls(data_dir, max_doc_bytes=max_doc_bytes,
                    max_depth=max_depth, compact_every=compact_every)
        for d in (store.segments_dir, store.compact_dir,
                  store.meta_dir, store.tmp_dir):
            os.makedirs(d, exist_ok=True)
        store._recover()
        return store

    def _path(self, rel: str) -> str:
        return os.path.join(self.data_dir, rel.replace("/", os.sep))

    def _compact_file_valid(self, data_rel: str,
                            manifest: dict[str, Any]) -> bool:
        """Structural check of a compact data file against its manifest.

        A compact file is an exact concatenation of its entries starting at
        offset 0, so truncation (or any tail corruption) is detected by
        comparing sizes, and every entry's length prefix must match the
        recorded length.  Anything suspicious makes the generation
        ineligible as a recovery base.
        """
        path = self._path(data_rel)
        try:
            size = os.path.getsize(path)
        except OSError:
            return False
        entries = manifest.get("entries")
        if not isinstance(entries, list):
            return False
        total = 0
        try:
            with open(path, "rb") as fh:
                for entry in entries:
                    off = int(entry["offset"])
                    length = int(entry["length"])
                    if off != total or length < 5:
                        return False
                    fh.seek(off)
                    head = fh.read(4)
                    if len(head) != 4:
                        return False
                    if struct.unpack("<i", head)[0] != length:
                        return False
                    total += length
        except (OSError, KeyError, TypeError, ValueError):
            return False
        if total != size:
            return False
        live = manifest.get("live_bytes")
        if live is not None and int(live) != size:
            return False
        return True

    def _recover(self) -> None:
        try:
            names = os.listdir(self.meta_dir)
        except FileNotFoundError:
            names = []

        # 1) Newest *valid* compact manifest is the base snapshot.  A
        #    truncated/corrupt newest generation is skipped in favour of the
        #    previous valid one (kept by the GC exactly for this fallback),
        #    so a bad file is never bound and tail commits replay on top of
        #    the older-but-sound base.
        valid_gens: list[tuple[int, dict[str, Any]]] = []
        for name in names:
            m = _C_RE.search(name)
            if not m:
                continue
            gen = int(m.group(1))
            try:
                with open(os.path.join(self.meta_dir, name), "rb") as fh:
                    manifest = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(manifest, dict):
                continue
            data_rel = manifest.get("file") or f"compact/c{gen:010d}.bson"
            if self._compact_file_valid(data_rel, manifest):
                valid_gens.append((gen, manifest))
        valid_gens.sort(key=lambda x: x[0])

        if valid_gens:
            gen, manifest = valid_gens[-1]
            self.compact_gen = gen
            self.compact_version = int(manifest.get("version", 0))
            self.compact_last_generation = gen
            self.compact_last_version = self.compact_version
            self.compact_last_live_bytes = int(
                manifest.get("live_bytes", 0) or 0)
            self.compact_base = {
                e["_id"]: Loc(e["file"], int(e["offset"]), int(e["length"]))
                for e in manifest.get("entries", [])
            }
            self.idx = dict(self.compact_base)
            if len(valid_gens) >= 2:
                pgen, pmanifest = valid_gens[-2]
                self.prev_compact_gen = pgen
                self.prev_compact_version = int(pmanifest.get("version", 0))

        # 2) Version commit manifests are the receipt log and tail deltas.
        version_manifests: list[dict[str, Any]] = []
        for name in names:
            m = _V_RE.search(name)
            if not m:
                continue
            try:
                with open(os.path.join(self.meta_dir, name), "rb") as fh:
                    manifest = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(manifest, dict) or "version" not in manifest:
                continue
            version_manifests.append(manifest)

        for manifest in sorted(version_manifests,
                               key=lambda x: int(x.get("version", 0))):
            n = int(manifest["version"])
            self.commits[n] = manifest
            ticket = manifest.get("request_id")
            if ticket:
                # First writer wins; manifests are version-unique anyway.
                self.receipts.setdefault(ticket, manifest)
            if n > self.compact_version:
                entries = manifest.get("entries", [])
                files = {e.get("file") for e in entries}
                if all(f and os.path.isfile(self._path(f)) for f in files):
                    for e in entries:
                        self.idx[e["_id"]] = Loc(
                            e["file"], int(e["offset"]), int(e["length"]))
                # else: the segment was reclaimed/corrupt after a fallback;
                # the receipt and the version counter survive regardless.

        # The version counter never moves backwards, even if the newest
        # commit manifests were lost but a compaction boundary exists.
        self.version = max([self.compact_version, *self.commits])

        # 3) Remove staging leftovers from processes killed mid-commit.
        try:
            for name in os.listdir(self.tmp_dir):
                try:
                    os.unlink(os.path.join(self.tmp_dir, name))
                except OSError:
                    pass
        except FileNotFoundError:
            pass

        self._invalidate_volume()

    # -- background maintenance -------------------------------------------

    def start(self) -> None:
        if self._maint_thread is not None:
            return
        self._maint_thread = threading.Thread(
            target=self._maintenance_loop, name="bson-maint", daemon=True)
        self._maint_thread.start()

    def stop(self) -> None:
        self._maint_stop.set()
        self._compact_wake.set()
        if self._maint_thread is not None:
            self._maint_thread.join(timeout=5)

    def request_compaction(self) -> None:
        self._compact_wake.set()

    def _maintenance_loop(self) -> None:
        interval = float(os.environ.get("MAINT_INTERVAL_SECONDS", "2") or 2)
        while not self._maint_stop.wait(timeout=max(0.2, interval)):
            try:
                if self._compact_wake.is_set():
                    self._compact_wake.clear()
                    self.compact_and_gc()
                else:
                    self.gc_obsolete()
                    self._maybe_size_based_compaction()
            except Exception as exc:  # never let the maintenance thread die
                self.compact_last_error = f"{type(exc).__name__}: {exc}"

    def _maybe_size_based_compaction(self) -> None:
        try:
            vol = self.volume_bytes()
            with self.lock:
                live = sum(l.length for l in self.idx.values())
                active = self.compact_active
            if not active and vol > live * 1.5 + 2 * 1024 * 1024:
                self.request_compaction()
        except Exception:
            pass

    # -- small helpers -----------------------------------------------------

    def tmp_path(self, prefix: str = "req") -> str:
        name = f"{prefix}-{uuid.uuid4().hex}.bson"
        return os.path.join(self.tmp_dir, name)

    def get_receipt(self, ticket: str) -> dict[str, Any] | None:
        with self.lock:
            return self.receipts.get(ticket)

    def quick_state(self) -> tuple[int, int, int]:
        with self.lock:
            return self.version, len(self.idx), sum(
                loc.length for loc in self.idx.values())

    def _write_json_atomic(self, subdir: str, name: str,
                           obj: dict[str, Any]) -> str:
        target_dir = os.path.join(self.data_dir, subdir)
        os.makedirs(target_dir, exist_ok=True)
        final = os.path.join(target_dir, name)
        tmp = os.path.join(target_dir, f".{name}.{uuid.uuid4().hex}.tmp")
        payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")
                             ).encode("utf-8")
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)
        fsync_dir(target_dir)
        return final

    def _read_loc(self, loc: Loc) -> bytes:
        path = self._path(loc.file)
        with open(path, "rb") as fh:
            fh.seek(loc.offset)
            data = fh.read(loc.length)
        if len(data) != loc.length:
            raise StoreError(
                500, "segment_truncated",
                f"stored document {loc.file}@{loc.offset} length "
                f"{loc.length} is unreadable ({len(data)} bytes)",
                file=loc.file, offset=loc.offset, expected=loc.length,
                actual=len(data),
            )
        return data

    def stream_loc(self, loc: Loc, sink: Callable[[bytes], None],
                   chunk: int = 65536) -> None:
        path = self._path(loc.file)
        with open(path, "rb") as fh:
            fh.seek(loc.offset)
            remaining = loc.length
            while remaining > 0:
                block = fh.read(min(chunk, remaining))
                if not block:
                    raise StoreError(
                        500, "segment_truncated",
                        f"stream ended early reading {loc.file}@{loc.offset}",
                        file=loc.file)
                sink(block)
                remaining -= len(block)

    def volume_bytes(self, *, force: bool = False) -> int:
        with self._vol_cache_lock:
            now = time.monotonic()
            if not force and self._vol_cache is not None:
                ts, value = self._vol_cache
                if now - ts < 0.5:
                    return value
        total = 0
        for root, _dirs, files in os.walk(self.data_dir):
            for name in files:
                try:
                    total += os.lstat(os.path.join(root, name)).st_size
                except FileNotFoundError:
                    continue
        with self._vol_cache_lock:
            self._vol_cache = (time.monotonic(), total)
        return total

    def _invalidate_volume(self) -> None:
        with self._vol_cache_lock:
            self._vol_cache = None

    # -- write commit ------------------------------------------------------

    def commit_write(
        self, ticket: str, sha256: str, spool_path: str,
        winners: dict[str, DocRecord], batch_result: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        """Publish a validated upload batch.

        Returns ``(manifest, outcome)`` where outcome is one of
        ``created`` / ``replay`` / ``conflict``.  On replay/conflict the
        caller-owned spool file is left untouched for the caller to remove;
        on created it has been renamed into the segment directory.
        """
        with self.lock:
            existing = self.receipts.get(ticket)
            if existing is not None:
                if (existing.get("body_sha256") == sha256
                        and existing.get("kind") == "write"):
                    return existing, "replay"
                return existing, "conflict"

            n = self.version + 1
            rel = f"segments/v{n:010d}.bson"
            final = self._path(rel)
            os.makedirs(self.segments_dir, exist_ok=True)
            os.replace(spool_path, final)
            fsync_file(final)
            fsync_dir(self.segments_dir)

            entries = [
                {"_id": doc_id, "file": rel,
                 "offset": rec.offset, "length": rec.length}
                for doc_id, rec in winners.items()
            ]
            manifest = {
                "version": n,
                "request_id": ticket,
                "kind": "write",
                "body_sha256": sha256,
                "created_at": now_iso(),
                "entries": entries,
                "result": batch_result,
            }
            self._write_json_atomic("meta", f"v{n:010d}.json", manifest)

            for e in entries:
                self.idx[e["_id"]] = Loc(
                    e["file"], int(e["offset"]), int(e["length"]))
            self.version = n
            self.commits[n] = manifest
            self.receipts[ticket] = manifest
            self._after_commit_locked(n)
            self._invalidate_volume()
            return manifest, "created"

    def apply_delete(
        self, ticket: str, sha256: str,
        operations: list[dict[str, str]],
    ) -> tuple[dict[str, Any], str]:
        """Atomically apply a batch of dot-path deletions.

        All rewrites are computed against the current index while holding
        the state lock; any failure leaves the store unchanged (and the
        staging file is removed).  Returns ``(manifest, outcome)``.
        """
        with self.lock:
            existing = self.receipts.get(ticket)
            if existing is not None:
                if (existing.get("body_sha256") == sha256
                        and existing.get("kind") == "delete"):
                    return existing, "replay"
                return existing, "conflict"

            base = dict(self.idx)
            n = self.version + 1
            rel = f"segments/v{n:010d}.bson"
            staging_rel = f"tmp/delete-{uuid.uuid4().hex}.bson"
            staging = self._path(staging_rel)
            os.makedirs(self.tmp_dir, exist_ok=True)

            entries: list[dict[str, Any]] = []
            details: list[dict[str, Any]] = []
            affected: set[str] = set()
            # Latest per-document bytes within this batch.  Operations on
            # the same _id accumulate in order: each op edits the output of
            # the previous one, so a path (or sub-path) removed earlier in
            # the batch is genuinely gone and re-touching it fails the
            # whole batch with 400 before anything is committed.
            current_docs: dict[str, bytes] = {}
            try:
                with open(staging, "wb") as out:
                    for index, op in enumerate(operations):
                        doc_id = op["_id"]
                        path = op["path"]
                        original = current_docs.get(doc_id)
                        if original is None:
                            loc = base.get(doc_id)
                            if loc is None:
                                raise StoreError(
                                    404, "document_not_found",
                                    f"operation {index}: document {doc_id!r} "
                                    "does not exist",
                                    op_index=index, _id=doc_id, path=path,
                                )
                            original = self._read_loc(loc)
                        rewritten = delete_dot_path(original, path)
                        current_docs[doc_id] = rewritten
                        off = out.tell()
                        out.write(rewritten)
                        entries.append({
                            "_id": doc_id, "file": rel,
                            "offset": off, "length": len(rewritten),
                        })
                        details.append({
                            "index": index, "_id": doc_id, "path": path,
                            "removed": True,
                        })
                        affected.add(doc_id)
                    out.flush()
                    os.fsync(out.fileno())

                final = self._path(rel)
                os.replace(staging, final)
                fsync_file(final)
                fsync_dir(self.segments_dir)

                manifest = {
                    "version": n,
                    "request_id": ticket,
                    "kind": "delete",
                    "body_sha256": sha256,
                    "created_at": now_iso(),
                    "entries": entries,
                    "result": {
                        "operations": len(operations),
                        "documents_rewritten": len(affected),
                        "details": details,
                    },
                }
                self._write_json_atomic("meta", f"v{n:010d}.json", manifest)

                # Entries are in operation order; later entries for the same
                # _id represent the cumulative rewrite and win.
                for e in entries:
                    self.idx[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
                self.version = n
                self.commits[n] = manifest
                self.receipts[ticket] = manifest
                self._after_commit_locked(n)
                self._invalidate_volume()
                return manifest, "created"
            except BSONError:
                self._unlink_quiet(staging)
                raise
            except StoreError:
                self._unlink_quiet(staging)
                raise
            except OSError as exc:
                self._unlink_quiet(staging)
                raise StoreError(500, "storage_error",
                                 f"delete commit failed: {exc}") from exc

    @staticmethod
    def _unlink_quiet(path: str) -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    def _after_commit_locked(self, version: int) -> None:
        if version % self.compact_every == 0:
            self._compact_wake.set()

    # -- snapshots / export ------------------------------------------------

    def acquire_snapshot(self, target_version: int | None = None
                          ) -> Snapshot:
        with self.lock:
            current = self.version
            if target_version is None:
                target_version = current
            if target_version < 0:
                raise StoreError(400, "bad_version",
                                 "version must be a non-negative integer")
            if target_version > current:
                raise StoreError(
                    400, "version_ahead",
                    f"requested version {target_version} is ahead of the "
                    f"current version {current}",
                    requested=target_version, current=current,
                )

            if target_version == current:
                items = sorted(self.idx.items(), key=lambda kv: kv[0])
                ver = current
            else:
                replayed = self._replay_locked(target_version)
                if replayed is None:
                    raise StoreError(
                        409, "version_unavailable",
                        f"version {target_version} predates the latest "
                        "compaction boundary and its segments were reclaimed",
                        requested=target_version,
                        compacted_version=self.compact_version,
                    )
                missing = sorted({
                    loc.file for loc in replayed.values()
                    if not os.path.isfile(self._path(loc.file))
                })
                if missing:
                    raise StoreError(
                        409, "version_unavailable",
                        f"version {target_version} references data files that "
                        "have been garbage collected; export the current "
                        "version instead",
                        requested=target_version, missing_files=missing[:8],
                    )
                items = sorted(replayed.items(), key=lambda kv: kv[0])
                ver = target_version

            snap = Snapshot(ver, items, self.pins)
            self.pins.acquire(snap._files)
            with self.pins._lock:
                self.pins.snapshots += 1
            return snap

    def _replay_locked(self, target: int) -> dict[str, Loc] | None:
        if self.compact_version > target:
            return None
        state = dict(self.compact_base)
        for n in sorted(self.commits):
            if self.compact_version < n <= target:
                for e in self.commits[n].get("entries", []):
                    state[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
        return state

    def get_document(self, doc_id: str) -> tuple[bytes, int] | None:
        with self.lock:
            loc = self.idx.get(doc_id)
            if loc is None:
                return None, 0
            length = loc.length
            # Pin the data file before dropping the state lock so the GC
            # cannot reclaim it between the index lookup and the read.
            self.pins.acquire({loc.file})
        try:
            return self._read_loc(loc), length
        finally:
            self.pins.release({loc.file})

    def list_documents(self) -> list[dict[str, Any]]:
        with self.lock:
            return [
                {"_id": doc_id, "bytes": loc.length, "file": loc.file}
                for doc_id, loc in sorted(self.idx.items(), key=lambda kv: kv[0])
            ]

    # -- compaction & garbage collection ----------------------------------

    def compact_and_gc(self) -> dict[str, Any]:
        """Run one compaction + GC cycle.  Serialized across threads."""
        if not self._compact_lock.acquire(timeout=300):
            raise StoreError(503, "compaction_busy",
                             "another compaction is still running")
        try:
            with self.lock:
                self.compact_active = True
                self.compact_last_started = now_iso()
                self.compact_last_error = None
            try:
                result = self._compact_once()
                removed = self.gc_obsolete()
                result["gc_removed"] = len(removed)
                result["gc_files"] = removed
                self._invalidate_volume()
                return result
            except Exception as exc:
                self.compact_last_error = f"{type(exc).__name__}: {exc}"
                raise
            finally:
                with self.lock:
                    self.compact_active = False
                    self.compact_runs += 1
                    self.compact_last_finished = now_iso()
        finally:
            self._compact_lock.release()

    def _compact_once(self) -> dict[str, Any]:
        with self.lock:
            snapshot = dict(self.idx)
            version_at_start = self.version
            gen = self.compact_gen + 1

        c_rel = f"compact/c{gen:010d}.bson"
        tmp_rel = f"tmp/c{gen:010d}.bson.tmp"
        tmp_path = self._path(tmp_rel)
        os.makedirs(self.compact_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        # Pin the (not yet existing) compact file for the whole write ->
        # rename -> manifest -> index-switch sequence.  The GC consults the
        # pin registry under the state lock, so a pinned file can never be
        # unlinked out from under the compaction that is publishing it.
        self.pins.acquire({c_rel})
        try:
            entries: list[dict[str, Any]] = []
            live_bytes = 0
            with open(tmp_path, "wb") as out:
                for doc_id in sorted(snapshot):
                    loc = snapshot[doc_id]
                    data = self._read_loc(loc)
                    off = out.tell()
                    out.write(data)
                    entries.append({
                        "_id": doc_id, "file": c_rel,
                        "offset": off, "length": len(data),
                    })
                    live_bytes += len(data)
                out.flush()
                os.fsync(out.fileno())

            final_c = self._path(c_rel)
            os.replace(tmp_path, final_c)
            fsync_file(final_c)
            fsync_dir(self.compact_dir)

            manifest = {
                "generation": gen,
                "version": version_at_start,
                "file": c_rel,
                "entries": entries,
                "live_bytes": live_bytes,
                "created_at": now_iso(),
            }
            self._write_json_atomic("meta", f"c{gen:010d}.json", manifest)

            with self.lock:
                new_idx: dict[str, Loc] = {
                    e["_id"]: Loc(c_rel, int(e["offset"]), int(e["length"]))
                    for e in entries
                }
                # Replay commits that landed while compaction was writing.
                for n in range(version_at_start + 1, self.version + 1):
                    commit = self.commits.get(n)
                    if commit is None:
                        continue
                    for e in commit.get("entries", []):
                        new_idx[e["_id"]] = Loc(
                            e["file"], int(e["offset"]), int(e["length"]))

                self.idx = new_idx
                self.prev_compact_gen = self.compact_gen
                self.prev_compact_version = self.compact_version
                self.compact_gen = gen
                self.compact_version = version_at_start
                self.compact_base = {
                    e["_id"]: Loc(c_rel, int(e["offset"]), int(e["length"]))
                    for e in entries
                }
                self.compact_last_generation = gen
                self.compact_last_version = version_at_start
                self.compact_last_live_bytes = live_bytes
        finally:
            self.pins.release({c_rel})

        return {
            "generation": gen,
            "version": version_at_start,
            "documents": len(entries),
            "live_bytes": live_bytes,
            "compact_file": c_rel,
        }

    @staticmethod
    def _slim_commit(manifest: dict[str, Any]) -> dict[str, Any]:
        """Strip replay data from a commit manifest, keeping the receipt.

        The per-document ``entries`` list (and per-operation ``details``)
        are only needed to reconstruct versions at or below the compaction
        retention boundary, which never happens; the idempotency receipt
        (``request_id`` / ``body_sha256`` / ``kind`` / ``version``) must
        survive forever so historical tickets keep resolving after
        compaction and across restarts.
        """
        slim = {
            "version": manifest.get("version"),
            "request_id": manifest.get("request_id"),
            "kind": manifest.get("kind"),
            "body_sha256": manifest.get("body_sha256"),
            "created_at": manifest.get("created_at"),
            "slim": True,
        }
        result = manifest.get("result")
        if isinstance(result, dict):
            slim["result"] = {k: v for k, v in result.items()
                              if k != "details"}
        return slim

    def _gc_pass_locked(self, keep_prev_gen: bool) -> list[str]:
        """One garbage-collection pass.  Caller must hold ``self.lock``.

        Retained on disk:

        * every data file referenced by the live index;
        * every pinned file (in-flight exports, reads, compactions);
        * every segment needed to replay versions newer than the retention
          boundary (so ``?version=N`` exports back to the compaction
          boundary keep working);
        * the newest compaction generation, plus (``keep_prev_gen``) the
          previous one as a recovery fallback.

        Commit manifests at or below the retention boundary are rewritten
        to slim receipts; compaction manifests older than the retained
        generations are removed.  This bounds metadata growth regardless of
        commit frequency.
        """
        referenced = {loc.file for loc in self.idx.values()}
        pinned = self.pins.pinned_files()

        if keep_prev_gen and self.prev_compact_gen > 0:
            keep_boundary = self.prev_compact_version
            keep_gens = {self.compact_gen, self.prev_compact_gen}
        else:
            keep_boundary = self.compact_version
            keep_gens = {self.compact_gen}

        replay_files: set[str] = set()
        for n, commit in self.commits.items():
            if n > keep_boundary:
                for e in commit.get("entries", []):
                    replay_files.add(e["file"])

        keep = referenced | pinned | replay_files
        removed: list[str] = []

        # 1) Slim commit manifests at or below the retention boundary.
        for n in sorted(self.commits):
            if n > keep_boundary:
                continue
            manifest = self.commits[n]
            if manifest.get("slim"):
                continue
            slimmed = self._slim_commit(manifest)
            try:
                self._write_json_atomic("meta", f"v{n:010d}.json", slimmed)
            except OSError:
                continue
            self.commits[n] = slimmed
            ticket = slimmed.get("request_id")
            if ticket and self.receipts.get(ticket) is manifest:
                self.receipts[ticket] = slimmed

        # 2) Reclaim unreferenced, unpinned data files.
        for subdir, pattern in (("segments", _VDATA_RE),
                                ("compact", _CDATA_RE)):
            directory = os.path.join(self.data_dir, subdir)
            if not os.path.isdir(directory):
                continue
            for name in os.listdir(directory):
                if not pattern.search(name):
                    continue
                rel = f"{subdir}/{name}"
                if rel in keep:
                    continue
                if subdir == "compact":
                    gen_match = re.search(r"c(\d{10})\.bson$", name)
                    if gen_match and int(gen_match.group(1)) in keep_gens:
                        continue
                try:
                    os.unlink(os.path.join(directory, name))
                    removed.append(rel)
                except FileNotFoundError:
                    continue
                except OSError:
                    continue

        # 3) Drop compaction manifests older than the retained generations
        #    (never touch newer ones: an in-flight compaction publishes its
        #    manifest before switching the index).
        try:
            meta_names = os.listdir(self.meta_dir)
        except FileNotFoundError:
            meta_names = []
        for name in meta_names:
            m = _C_RE.search(name)
            if not m:
                continue
            gen = int(m.group(1))
            if gen in keep_gens or gen > self.compact_gen:
                continue
            try:
                os.unlink(os.path.join(self.meta_dir, name))
                removed.append(f"meta/{name}")
            except FileNotFoundError:
                continue
            except OSError:
                continue

        # 4) Reap crash leftovers in tmp (never touch files that are
        #    actively being written; staging names are unique and
        #    short-lived, so only old leftovers are removed).
        try:
            for name in os.listdir(self.tmp_dir):
                if name.startswith("."):
                    continue
                path = os.path.join(self.tmp_dir, name)
                try:
                    age = time.time() - os.path.getmtime(path)
                except OSError:
                    continue
                if age > 300:  # only old leftovers
                    try:
                        os.unlink(path)
                        removed.append(f"tmp/{name}")
                    except OSError:
                        pass
        except FileNotFoundError:
            pass

        return removed

    def gc_obsolete(self) -> list[str]:
        """Delete files no longer reachable, keeping the disk budget.

        The whole pass runs under the state lock so the referenced set,
        the pin registry and the compaction generation cannot change
        mid-scan; readers/snapshots pin their files under the same lock.

        The previous compaction generation is retained as a recovery
        fallback while the volume stays within ``1.2 * live + 2 MiB``; if
        the budget is exceeded the pass escalates and reclaims it too.
        """
        with self.lock:
            removed = self._gc_pass_locked(keep_prev_gen=True)
            live = sum(loc.length for loc in self.idx.values())
            budget = int(live * 1.2 + 2 * 1024 * 1024)
            if self.volume_bytes(force=True) > budget \
                    and self.prev_compact_gen > 0:
                removed += self._gc_pass_locked(keep_prev_gen=False)
                # The fallback generation was reclaimed under disk
                # pressure; stop retaining segments for it.
                self.prev_compact_gen = 0
                self.prev_compact_version = 0
            if removed:
                self._invalidate_volume()
            return removed

    # -- observability -----------------------------------------------------

    def stats(self) -> dict[str, Any]:
        with self.lock:
            version = self.version
            documents = len(self.idx)
            live_bytes = sum(loc.length for loc in self.idx.values())
            compaction = {
                "active": self.compact_active,
                "runs": self.compact_runs,
                "generation": self.compact_gen,
                "compacted_version": self.compact_version,
                "last_generation": self.compact_last_generation,
                "last_version": self.compact_last_version,
                "last_live_bytes": self.compact_last_live_bytes,
                "last_started_at": self.compact_last_started,
                "last_finished_at": self.compact_last_finished,
                "last_error": self.compact_last_error,
            }
            receipts = len(self.receipts)
        volume = self.volume_bytes()
        return {
            "ok": True,
            "service": "bson-archive",
            "version": version,
            "documents": documents,
            "live_bytes": live_bytes,
            "volume_bytes": volume,
            "data_dir": self.data_dir,
            "receipts": receipts,
            "pinned_exports": self.pins.snapshots,
            "compaction": compaction,
            "limits": {
                "max_doc_bytes": self.max_doc_bytes,
                "max_depth": self.max_depth,
                "compact_every": self.compact_every,
            },
            "disk_budget": {
                "max_volume_for_live": int(live_bytes * 1.2 + 2 * 1024 * 1024),
                "within_budget": volume <= int(live_bytes * 1.2 + 2 * 1024 * 1024),
            },
        }


# Re-exported for convenience in tests.
__all__ = [
    "Store", "StoreError", "TicketConflict", "Snapshot", "Loc",
    "fsync_dir", "hashlib", "shutil",
]
