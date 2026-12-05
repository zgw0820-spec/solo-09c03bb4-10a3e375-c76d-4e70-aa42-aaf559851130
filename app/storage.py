"""Storage and domain logic for the video preservation service.

Layout under ``DATA_DIR``::

    ring/seg-000000000001.bin      # circular recording area (newest N)
    preserve/seg-000000000001.bin   # one immutable copy per preserved seq
    tmp/                             # upload / export temp files
    state.db                         # SQLite metadata

The recording ring and the preservation store are independent: rotating a
segment out of ``ring/`` never touches the copy in ``preserve/``, so bytes of
accepted orders remain retrievable forever (within the configured volume).

Quota is counted as the number of DISTINCT segment sequence numbers covered by
all accepted orders. Overlapping order windows share a segment and therefore
pay the quota (and the preservation byte cost) only once.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
import uuid
import zipfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from . import config


# --------------------------------------------------------------------------- #
# Domain errors (mapped to HTTP responses by app.main)
# --------------------------------------------------------------------------- #
class StoreError(Exception):
    """Base class for store-level rejections."""


class InvalidAnchor(StoreError):
    def __init__(self, anchor_seq: int, half: int):
        self.anchor_seq = anchor_seq
        self.half = half
        super().__init__(
            f"anchor_seq={anchor_seq} is too small: a preservation window of "
            f"+/-{half} needs anchor_seq >= {half + 1}"
        )


class MissingSegments(StoreError):
    """One or more already-recorded window segments are gone from both the
    recording ring and the preservation store."""

    def __init__(self, missing_seqs: list[int], window: list[int], latest_seq: int | None):
        self.missing_seqs = missing_seqs
        self.window = window
        self.latest_seq = latest_seq
        super().__init__(
            "whole preservation order rejected: recorded segments missing "
            f"(rotated out of the ring and not covered by an earlier order): "
            f"{missing_seqs}"
        )


class QuotaExceeded(StoreError):
    def __init__(
        self,
        *,
        limit: int,
        used: int,
        window: list[int],
        new_unique: list[int],
        would_use: int,
    ):
        self.limit = limit
        self.used = used
        self.window = window
        self.new_unique = new_unique
        self.would_use = would_use
        super().__init__(
            f"preservation quota exceeded: {used}/{limit} segments used, "
            f"this order adds {len(new_unique)} new unique segment(s) -> "
            f"{would_use}/{limit}; order rejected in full"
        )


class OrderNotFound(StoreError):
    def __init__(self, order_id: str):
        self.order_id = order_id
        super().__init__(f"preservation order not found: {order_id}")


class OrderNotReady(StoreError):
    def __init__(self, order_id: str, pending_seqs: list[int]):
        self.order_id = order_id
        self.pending_seqs = pending_seqs
        super().__init__(
            f"order {order_id} is not ready for download; "
            f"segments not yet preserved: {pending_seqs}"
        )


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def segment_filename(seq: int) -> str:
    return f"seg-{seq:012d}.bin"


def window_for(anchor_seq: int, half: int = config.WINDOW_HALF) -> list[int]:
    return [anchor_seq + offset for offset in range(-half, half + 1)]


# --------------------------------------------------------------------------- #
# Store
# --------------------------------------------------------------------------- #
class ArchiveStore:
    """Thread-safe metadata + file store.

    A single SQLite connection is serialised by ``_lock``; every mutation runs
    in an explicit ``BEGIN IMMEDIATE`` transaction with rollback on error.
    FastAPI sync route handlers run in a thread pool and the async upload
    handler offloads the commit to a worker thread, so the lock keeps every
    state transition atomic.
    """

    def __init__(self, db_path: Path | None = None) -> None:
        config.ensure_dirs()
        self._lock = threading.RLock()
        self.db_path = db_path or config.DB_PATH
        self.conn = sqlite3.connect(
            str(self.db_path), check_same_thread=False, isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=10000")
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    @contextmanager
    def _tx(self) -> Iterator[None]:
        """Explicit write transaction (autocommit connection)."""
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    # -- schema / meta ----------------------------------------------------- #
    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                -- Segments currently present in the circular recording ring.
                CREATE TABLE IF NOT EXISTS segments (
                    seq         INTEGER PRIMARY KEY,
                    size        INTEGER NOT NULL,
                    sha256      TEXT NOT NULL,
                    ingested_at TEXT NOT NULL
                );

                -- One immutable byte copy per sequence that has been
                -- preserved for at least one accepted order.
                CREATE TABLE IF NOT EXISTS preserved_segments (
                    seq          INTEGER PRIMARY KEY,
                    size         INTEGER NOT NULL,
                    sha256       TEXT NOT NULL,
                    path         TEXT NOT NULL,
                    preserved_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS orders (
                    id           TEXT PRIMARY KEY,
                    anchor_seq   INTEGER NOT NULL UNIQUE,
                    status       TEXT NOT NULL CHECK (status IN ('accepted', 'complete')),
                    created_at   TEXT NOT NULL,
                    completed_at TEXT
                );

                CREATE TABLE IF NOT EXISTS order_segments (
                    order_id TEXT NOT NULL,
                    seq      INTEGER NOT NULL,
                    offset_  INTEGER NOT NULL,
                    PRIMARY KEY (order_id, seq)
                ) WITHOUT ROWID;

                CREATE INDEX IF NOT EXISTS idx_order_segments_seq
                    ON order_segments(seq);
                """
            )

    def _meta_get_int(self, key: str) -> int | None:
        row = self.conn.execute(
            "SELECT value FROM meta WHERE key = ?", (key,)
        ).fetchone()
        return int(row["value"]) if row is not None else None

    def _meta_set(self, key: str, value: Any) -> None:
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, str(value)),
        )

    # -- path helpers ------------------------------------------------------ #
    @staticmethod
    def ring_path(seq: int) -> Path:
        return config.RING_DIR / segment_filename(seq)

    @staticmethod
    def preserve_path(seq: int) -> Path:
        return config.PRESERVE_DIR / segment_filename(seq)

    def raw_bytes_path(self, seq: int) -> Path | None:
        """Return the best available on-disk path for a segment's bytes.

        Preservation copy wins (it survives rotation); otherwise the ring
        copy is served while it is still in the recording area.
        """
        preserved = self.preserve_path(seq)
        if preserved.is_file():
            return preserved
        ring = self.ring_path(seq)
        if ring.is_file():
            return ring
        return None

    # -- ingestion --------------------------------------------------------- #
    def commit_upload(
        self, seq: int, tmp_path: Path, size: int, sha256: str
    ) -> dict[str, Any]:
        """Publish a streamed upload: move into the ring, fan out to
        preservation stores of accepted orders, rotate the ring, refresh
        order statuses."""
        if seq < 1:
            raise StoreError(f"segment seq must be >= 1, got {seq}")
        tmp_path = Path(tmp_path)
        with self._lock, self._tx():
            ring_target = self.ring_path(seq)
            try:
                os.replace(tmp_path, ring_target)
            except OSError:
                tmp_path.unlink(missing_ok=True)
                raise

            ts = now_iso()
            self.conn.execute(
                "INSERT INTO segments(seq, size, sha256, ingested_at) "
                "VALUES(?, ?, ?, ?) "
                "ON CONFLICT(seq) DO UPDATE SET size = excluded.size, "
                "sha256 = excluded.sha256, ingested_at = excluded.ingested_at",
                (seq, size, sha256, ts),
            )

            previous_latest = self._meta_get_int("latest_seq")
            latest_seq = seq if previous_latest is None else max(previous_latest, seq)
            self._meta_set("latest_seq", latest_seq)

            # Fan the just-arrived segment out to any accepted order waiting
            # for it. Done BEFORE ring rotation so the source is sure to exist.
            copied: list[int] = []
            covered = self.conn.execute(
                "SELECT 1 FROM order_segments WHERE seq = ? LIMIT 1", (seq,)
            ).fetchone()
            already_preserved = self.conn.execute(
                "SELECT 1 FROM preserved_segments WHERE seq = ?", (seq,)
            ).fetchone()
            if covered is not None and already_preserved is None:
                if self._copy_ring_to_preserve_locked(seq, expected_sha=sha256):
                    copied.append(seq)

            # Circular retention: drop ring segments at or below the cutoff.
            cutoff = latest_seq - config.RING_KEEP_SEGMENTS
            evicted: list[int] = []
            if cutoff >= 0:
                old_rows = self.conn.execute(
                    "SELECT seq FROM segments WHERE seq <= ? ORDER BY seq",
                    (cutoff,),
                ).fetchall()
                for row in old_rows:
                    old_seq = row["seq"]
                    try:
                        self.ring_path(old_seq).unlink(missing_ok=True)
                    except OSError:
                        pass
                    self.conn.execute("DELETE FROM segments WHERE seq = ?", (old_seq,))
                    evicted.append(old_seq)

            # Refresh completeness of every order touching this segment.
            order_ids = [
                row["order_id"]
                for row in self.conn.execute(
                    "SELECT DISTINCT order_id FROM order_segments WHERE seq = ?",
                    (seq,),
                ).fetchall()
            ]
            for order_id in order_ids:
                self._refresh_order_status_locked(order_id)

            ring_summary = self._ring_summary_locked()
            return {
                "seq": seq,
                "size": size,
                "sha256": sha256,
                "latest_seq": latest_seq,
                "evicted_seqs": evicted,
                "copied_to_preserve": copied,
                "ring": ring_summary,
            }

    # -- preservation copies ---------------------------------------------- #
    def _copy_ring_to_preserve_locked(
        self, seq: int, expected_sha: str | None = None
    ) -> bool:
        """Copy ``ring/seg-{seq}`` into the preserve store atomically.

        Returns True when a new byte copy was written. The copy is hashed so
        the registered checksum refers to the preserved bytes themselves.
        """
        src = self.ring_path(seq)
        dst = self.preserve_path(seq)
        if not src.is_file():
            return False
        if dst.is_file() and self.conn.execute(
            "SELECT 1 FROM preserved_segments WHERE seq = ?", (seq,)
        ).fetchone():
            return False

        tmp_dst = config.PRESERVE_DIR / f".copy-{segment_filename(seq)}-{uuid.uuid4().hex}.tmp"
        digest = hashlib.sha256()
        size = 0
        try:
            with src.open("rb") as fin, tmp_dst.open("wb") as fout:
                while True:
                    chunk = fin.read(1024 * 1024)
                    if not chunk:
                        break
                    fout.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
                fout.flush()
                os.fsync(fout.fileno())
            os.replace(tmp_dst, dst)
        except OSError:
            tmp_dst.unlink(missing_ok=True)
            raise

        actual_sha = digest.hexdigest()
        if expected_sha is not None and actual_sha != expected_sha:
            # Preserved bytes must be byte-identical to the upload.
            dst.unlink(missing_ok=True)
            raise StoreError(
                f"checksum mismatch while preserving seq={seq}: "
                f"upload={expected_sha} copy={actual_sha}"
            )

        self.conn.execute(
            "INSERT OR IGNORE INTO preserved_segments(seq, size, sha256, path, preserved_at) "
            "VALUES(?, ?, ?, ?, ?)",
            (seq, size, actual_sha, str(dst), now_iso()),
        )
        return True

    # -- orders ------------------------------------------------------------ #
    def create_order(self, anchor_seq: int) -> dict[str, Any]:
        """Validate and accept a preservation order.

        Idempotent on ``anchor_seq``: a repeated submission with the same
        anchor returns the original order (the HTTP layer chooses 200 vs
        201 based on ``replayed``).
        """
        if anchor_seq < config.WINDOW_HALF + 1:
            raise InvalidAnchor(anchor_seq, config.WINDOW_HALF)

        window = window_for(anchor_seq)
        with self._lock, self._tx():
            existing = self.conn.execute(
                "SELECT id FROM orders WHERE anchor_seq = ?", (anchor_seq,)
            ).fetchone()
            if existing is not None:
                return self._order_detail_locked(existing["id"], replayed=True)

            latest_seq = self._meta_get_int("latest_seq")

            # 1) Missing-old check: every window seq that should already have
            #    been recorded (seq <= latest) must still have retrievable
            #    bytes — either in the ring or in an existing preserve copy.
            missing: list[int] = []
            for seq in window:
                preserved = self.conn.execute(
                    "SELECT 1 FROM preserved_segments WHERE seq = ?", (seq,)
                ).fetchone()
                in_ring = self.conn.execute(
                    "SELECT 1 FROM segments WHERE seq = ?", (seq,)
                ).fetchone()
                if preserved is not None or in_ring is not None:
                    continue
                if latest_seq is None or seq <= latest_seq:
                    missing.append(seq)
            if missing:
                # Exception rolls back the transaction; nothing was written.
                raise MissingSegments(missing, window, latest_seq)

            # 2) Quota check over the UNION of all accepted orders' windows.
            used_seqs = {
                row["seq"] for row in self.conn.execute("SELECT DISTINCT seq FROM order_segments")
            }
            new_unique = [seq for seq in window if seq not in used_seqs]
            would_use = len(used_seqs) + len(new_unique)
            if would_use > config.PRESERVE_QUOTA_SEGMENTS:
                raise QuotaExceeded(
                    limit=config.PRESERVE_QUOTA_SEGMENTS,
                    used=len(used_seqs),
                    window=window,
                    new_unique=new_unique,
                    would_use=would_use,
                )

            # 3) Accept: persist order + its five segment reservations
            #    (future segments count toward quota immediately).
            order_id = "ORD-" + uuid.uuid4().hex[:12].upper()
            created_at = now_iso()
            self.conn.execute(
                "INSERT INTO orders(id, anchor_seq, status, created_at) "
                "VALUES(?, ?, 'accepted', ?)",
                (order_id, anchor_seq, created_at),
            )
            for offset, seq in zip(
                range(-config.WINDOW_HALF, config.WINDOW_HALF + 1), window
            ):
                self.conn.execute(
                    "INSERT INTO order_segments(order_id, seq, offset_) VALUES(?, ?, ?)",
                    (order_id, seq, offset),
                )

            # 4) Materialise every already-available segment into the preserve
            #    store now. Future segments are copied by the upload hook.
            for seq in window:
                already = self.conn.execute(
                    "SELECT 1 FROM preserved_segments WHERE seq = ?", (seq,)
                ).fetchone()
                if already is None:
                    self._copy_ring_to_preserve_locked(seq)

            self._refresh_order_status_locked(order_id)
            return self._order_detail_locked(order_id, replayed=False)

    def _refresh_order_status_locked(self, order_id: str) -> None:
        row = self.conn.execute(
            "SELECT status FROM orders WHERE id = ?", (order_id,)
        ).fetchone()
        if row is None:
            return
        total = self.conn.execute(
            "SELECT COUNT(*) AS n FROM order_segments WHERE order_id = ?", (order_id,)
        ).fetchone()["n"]
        done = self.conn.execute(
            "SELECT COUNT(*) AS n FROM order_segments os "
            "JOIN preserved_segments ps ON ps.seq = os.seq "
            "WHERE os.order_id = ?",
            (order_id,),
        ).fetchone()["n"]
        if done >= total and row["status"] != "complete":
            self.conn.execute(
                "UPDATE orders SET status = 'complete', completed_at = ? WHERE id = ?",
                (now_iso(), order_id),
            )

    def _order_detail_locked(self, order_id: str, *, replayed: bool) -> dict[str, Any]:
        order = self.conn.execute(
            "SELECT * FROM orders WHERE id = ?", (order_id,)
        ).fetchone()
        if order is None:
            raise OrderNotFound(order_id)
        rows = self.conn.execute(
            "SELECT os.seq AS seq, os.offset_ AS offset_, "
            "ps.size AS size, ps.sha256 AS sha256, ps.preserved_at AS preserved_at "
            "FROM order_segments os "
            "LEFT JOIN preserved_segments ps ON ps.seq = os.seq "
            "WHERE os.order_id = ? ORDER BY os.offset_",
            (order_id,),
        ).fetchall()
        segments = [
            {
                "seq": row["seq"],
                "offset": row["offset_"],
                "state": "preserved" if row["size"] is not None else "pending",
                "size": row["size"],
                "sha256": row["sha256"],
                "preserved_at": row["preserved_at"],
            }
            for row in rows
        ]
        pending = [s["seq"] for s in segments if s["state"] == "pending"]
        return {
            "id": order["id"],
            "anchor_seq": order["anchor_seq"],
            "window": [s["seq"] for s in segments],
            "status": order["status"],
            "ready": not pending,
            "replayed": replayed,
            "created_at": order["created_at"],
            "completed_at": order["completed_at"],
            "segments": segments,
            "pending_seqs": pending,
        }

    def get_order(self, order_id: str) -> dict[str, Any]:
        with self._lock:
            return self._order_detail_locked(order_id, replayed=False)

    def list_orders(self) -> list[dict[str, Any]]:
        with self._lock:
            ids = [
                r["id"]
                for r in self.conn.execute(
                    "SELECT id FROM orders ORDER BY created_at, rowid"
                ).fetchall()
            ]
            return [self._order_detail_locked(oid, replayed=False) for oid in ids]

    def order_preserved_files(self, order_id: str) -> list[dict[str, Any]]:
        """Return the actual preserved files backing a ready order."""
        detail = self.get_order(order_id)
        if not detail["ready"]:
            raise OrderNotReady(order_id, detail["pending_seqs"])
        files: list[dict[str, Any]] = []
        for seg in detail["segments"]:
            path = self.preserve_path(seg["seq"])
            if not path.is_file():  # defensive: DB says preserved but file gone
                raise OrderNotReady(order_id, [seg["seq"]])
            files.append(
                {
                    "seq": seg["seq"],
                    "offset": seg["offset"],
                    "path": path,
                    "arcname": f"segments/{segment_filename(seg['seq'])}",
                    "size": seg["size"],
                    "sha256": seg["sha256"],
                }
            )
        return files

    def build_order_zip(self, order_id: str) -> Path:
        """Build a STORED (uncompressed, byte-faithful) ZIP with the five
        original segment files plus a MANIFEST.json. Returns the temp path."""
        files = self.order_preserved_files(order_id)
        detail = self.get_order(order_id)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f"order-{order_id}-", suffix=".zip", dir=str(config.TMP_DIR)
        )
        os.close(fd)
        zip_path = Path(tmp_name)
        manifest = {
            "order_id": order_id,
            "anchor_seq": detail["anchor_seq"],
            "created_at": detail["created_at"],
            "downloaded_at": now_iso(),
            "packaging": "zip/STORED; each segment is the exact uploaded byte stream",
            "segments": [
                {
                    "seq": f["seq"],
                    "offset": f["offset"],
                    "file": f["arcname"],
                    "size": f["size"],
                    "sha256": f["sha256"],
                }
                for f in files
            ],
        }
        try:
            with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_STORED) as zf:
                for item in files:
                    zf.write(item["path"], arcname=item["arcname"])
                zf.writestr(
                    "MANIFEST.json",
                    json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8"),
                )
        except OSError:
            zip_path.unlink(missing_ok=True)
            raise
        return zip_path

    # -- queries ----------------------------------------------------------- #
    def latest_seq(self) -> int | None:
        with self._lock:
            return self._meta_get_int("latest_seq")

    def list_ring_segments(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT seq, size, sha256, ingested_at FROM segments ORDER BY seq"
            ).fetchall()
            return [dict(r) for r in rows]

    def segment_meta(self, seq: int) -> dict[str, Any]:
        with self._lock:
            ring = self.conn.execute(
                "SELECT seq, size, sha256, ingested_at FROM segments WHERE seq = ?",
                (seq,),
            ).fetchone()
            preserved = self.conn.execute(
                "SELECT seq, size, sha256, preserved_at FROM preserved_segments WHERE seq = ?",
                (seq,),
            ).fetchone()
            return {
                "seq": seq,
                "in_ring": ring is not None and self.ring_path(seq).is_file(),
                "preserved": preserved is not None,
                "ring": dict(ring) if ring else None,
                "preserve": dict(preserved) if preserved else None,
                "available_bytes": self.raw_bytes_path(seq) is not None,
            }

    def _ring_summary_locked(self) -> dict[str, Any]:
        row = self.conn.execute(
            "SELECT COUNT(*) AS n, COALESCE(MIN(seq), 0) AS oldest, "
            "COALESCE(MAX(seq), 0) AS newest, COALESCE(SUM(size), 0) AS bytes "
            "FROM segments"
        ).fetchone()
        return {
            "segments": row["n"],
            "oldest_seq": row["oldest"] or None,
            "newest_seq": row["newest"] or None,
            "bytes": row["bytes"],
            "keep_n": config.RING_KEEP_SEGMENTS,
        }

    def stats(self) -> dict[str, Any]:
        with self._lock:
            ring = self._ring_summary_locked()
            used = self.conn.execute(
                "SELECT COUNT(DISTINCT seq) AS n FROM order_segments"
            ).fetchone()["n"]
            reserved_seqs = [
                r["seq"]
                for r in self.conn.execute(
                    "SELECT DISTINCT seq FROM order_segments ORDER BY seq"
                ).fetchall()
            ]
            pres = self.conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(size), 0) AS bytes "
                "FROM preserved_segments"
            ).fetchone()
            orders = self.conn.execute(
                "SELECT COUNT(*) AS total, "
                "SUM(CASE WHEN status = 'complete' THEN 1 ELSE 0 END) AS complete "
                "FROM orders"
            ).fetchone()
            quota = config.PRESERVE_QUOTA_SEGMENTS
            return {
                "service": "conveyor-video-preserve",
                "config": {
                    "data_dir": str(config.DATA_DIR),
                    "ring_keep_segments": config.RING_KEEP_SEGMENTS,
                    "preserve_quota_segments": quota,
                    "window_half": config.WINDOW_HALF,
                },
                "ring": ring,
                "preservation": {
                    "quota_segments": quota,
                    "used_segments": used,
                    "remaining_segments": max(0, quota - used),
                    "reserved_unique_seqs": reserved_seqs,
                    "preserved_segment_count": pres["n"],
                    # Extra bytes physically written into the preservation
                    # store (one copy per unique preserved segment).
                    "preserved_bytes_written": pres["bytes"],
                    "orders_total": orders["total"] or 0,
                    "orders_complete": orders["complete"] or 0,
                },
            }

    def health(self) -> dict[str, Any]:
        with self._lock:
            try:
                self.conn.execute("SELECT 1").fetchone()
                db_ok = True
            except sqlite3.Error:
                db_ok = False
            return {
                "status": "ok" if db_ok else "degraded",
                "time": now_iso(),
                "latest_seq": self._meta_get_int("latest_seq"),
            }


# Module-level singleton used by the FastAPI app.
store = ArchiveStore()
