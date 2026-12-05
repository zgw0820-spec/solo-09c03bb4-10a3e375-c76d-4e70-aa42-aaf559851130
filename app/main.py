"""FastAPI application: conveyor emergency-stop video preservation.

Endpoint overview
-----------------
Recording / ingestion
    PUT  /api/segments/{seq}        Upload one raw equal-length clip (body = bytes)
    POST /api/segments              Upload one clip as multipart/form-data
    GET  /api/segments/latest       Highest recorded sequence number
    GET  /api/segments              Segments currently in the ring
    GET  /api/segments/{seq}        Metadata + where the bytes live
    GET  /api/segments/{seq}/raw    Original bytes (preserve copy preferred)

Preservation orders
    POST /api/orders                Create order for anchor +/- 2 (idempotent)
    GET  /api/orders                List all orders
    GET  /api/orders/{id}           Order + per-segment preservation state
    POST /api/orders/{id}/revise    Correct a wrong anchor: replace the window
    GET  /api/orders/{id}/download  ZIP of the five original clips (when ready)

Operations
    GET  /api/stats                 Quota usage + extra preservation bytes
    GET  /api/health                Liveness/readiness
    GET  /docs                      Interactive OpenAPI UI
"""
from __future__ import annotations

import hashlib
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from starlette.background import BackgroundTask

from . import config
from .schemas import OrderCreateRequest, OrderReviseRequest
from .storage import (
    AnchorInUse,
    AnchorNotRecorded,
    InvalidAnchor,
    MissingSegments,
    OrderNotReady,
    OrderNotFound,
    QuotaExceeded,
    StoreError,
    segment_filename,
    store,
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    config.ensure_dirs()
    print(
        "[video-preserve] starting "
        f"DATA_DIR={config.DATA_DIR} "
        f"RING_KEEP_SEGMENTS={config.RING_KEEP_SEGMENTS} "
        f"PRESERVE_QUOTA_SEGMENTS={config.PRESERVE_QUOTA_SEGMENTS} "
        f"WINDOW_HALF={config.WINDOW_HALF}",
        flush=True,
    )
    yield
    store.close()


app = FastAPI(
    title="输送带急停录像保全服务",
    description=(
        "单路连续编号等长录像片段的循环录制与急停保全：按最新已录片号申请 "
        "当段及前后各两段（共 5 段），保全按去重片数限额，重叠共用，"
        "待录片段占名额；五段齐备后开放 ZIP 下载。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
async def _stream_body_to_temp(request: Request) -> tuple[Path, int, str]:
    """Stream a raw request body to a temp file while hashing it."""
    config.TMP_DIR.mkdir(parents=True, exist_ok=True)
    tmp = config.TMP_DIR / f"upload-{uuid.uuid4().hex}.part"
    digest = hashlib.sha256()
    size = 0
    try:
        with tmp.open("wb") as out:
            async for chunk in request.stream():
                if not chunk:
                    continue
                out.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    if size == 0:
        tmp.unlink(missing_ok=True)
        raise HTTPException(
            status_code=400,
            detail={"code": "empty_segment", "message": "uploaded segment body is empty"},
        )
    return tmp, size, digest.hexdigest()


def _error_detail(code: str, message: str, **extra) -> dict:
    return {"code": code, "message": message, **extra}


# --------------------------------------------------------------------------- #
# Operational endpoints
# --------------------------------------------------------------------------- #
@app.get("/", include_in_schema=False)
def root() -> dict:
    return {
        "service": "conveyor-video-preserve",
        "version": app.version,
        "docs": "/docs",
        "endpoints": [
            "PUT /api/segments/{seq}",
            "POST /api/segments",
            "GET /api/segments/latest",
            "GET /api/segments",
            "GET /api/segments/{seq}",
            "GET /api/segments/{seq}/raw",
            "POST /api/orders",
            "GET /api/orders",
            "GET /api/orders/{id}",
            "POST /api/orders/{id}/revise",
            "GET /api/orders/{id}/download",
            "GET /api/stats",
            "GET /api/health",
        ],
    }


@app.get("/api/health", tags=["ops"])
def health() -> dict:
    return store.health()


@app.get("/api/stats", tags=["ops"])
def stats() -> dict:
    """Current quota occupation and extra bytes written for preservation."""
    return store.stats()


# --------------------------------------------------------------------------- #
# Recording / ingestion
# --------------------------------------------------------------------------- #
@app.get("/api/segments/latest", tags=["segments"])
def latest_segment() -> dict:
    latest = store.latest_seq()
    return {
        "latest_seq": latest,
        "next_seq": 1 if latest is None else latest + 1,
        "ring_keep_segments": config.RING_KEEP_SEGMENTS,
    }


@app.get("/api/segments", tags=["segments"])
def list_segments() -> dict:
    segments = store.list_ring_segments()
    return {"count": len(segments), "segments": segments}


@app.get("/api/segments/{seq}", tags=["segments"])
def segment_metadata(seq: int) -> dict:
    if seq < 1:
        raise HTTPException(
            status_code=400,
            detail=_error_detail("invalid_seq", "segment seq must be >= 1", seq=seq),
        )
    return store.segment_meta(seq)


@app.get("/api/segments/{seq}/raw", tags=["segments"])
def segment_raw(seq: int) -> FileResponse:
    if seq < 1:
        raise HTTPException(
            status_code=400,
            detail=_error_detail("invalid_seq", "segment seq must be >= 1", seq=seq),
        )
    path = store.raw_bytes_path(seq)
    if path is None:
        raise HTTPException(
            status_code=404,
            detail=_error_detail(
                "segment_not_found",
                f"segment {seq} is not available in ring or preserve store",
                seq=seq,
            ),
        )
    return FileResponse(
        path,
        media_type="application/octet-stream",
        filename=segment_filename(seq),
    )


@app.put("/api/segments/{seq}", status_code=201, tags=["segments"])
async def upload_segment_raw(seq: int, request: Request) -> JSONResponse:
    """Upload one segment whose sequence number is ``seq``.

    The request body is the raw clip bytes (use ``curl --data-binary``).
    Segments belong to one channel and are numbered consecutively; equal
    length is a property of the feed and is not enforced by the server.
    """
    if seq < 1:
        raise HTTPException(
            status_code=400,
            detail=_error_detail("invalid_seq", "segment seq must be >= 1", seq=seq),
        )
    tmp, size, sha256 = await _stream_body_to_temp(request)
    try:
        result = await anyio.to_thread.run_sync(
            store.commit_upload, seq, tmp, size, sha256
        )
    except StoreError as exc:
        tmp.unlink(missing_ok=True)
        raise HTTPException(
            status_code=400,
            detail=_error_detail("upload_rejected", str(exc), seq=seq),
        ) from exc
    return JSONResponse(status_code=201, content={"ok": True, "ingest": "raw", **result})


@app.post("/api/segments", status_code=201, tags=["segments"])
async def upload_segment_multipart(
    seq: int = Form(..., description="Consecutive segment sequence number"),
    file: UploadFile = File(..., description="Clip bytes"),
) -> JSONResponse:
    """Multipart alternative: form fields ``seq`` and ``file``."""
    if seq < 1:
        raise HTTPException(
            status_code=400,
            detail=_error_detail("invalid_seq", "segment seq must be >= 1", seq=seq),
        )
    config.TMP_DIR.mkdir(parents=True, exist_ok=True)
    tmp = config.TMP_DIR / f"upload-{uuid.uuid4().hex}.part"
    digest = hashlib.sha256()
    size = 0
    try:
        with tmp.open("wb") as out:
            while True:
                chunk = await file.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    finally:
        await file.close()
    if size == 0:
        tmp.unlink(missing_ok=True)
        raise HTTPException(
            status_code=400,
            detail=_error_detail("empty_segment", "uploaded file is empty", seq=seq),
        )
    try:
        result = await anyio.to_thread.run_sync(
            store.commit_upload, seq, tmp, size, digest.hexdigest()
        )
    except StoreError as exc:
        tmp.unlink(missing_ok=True)
        raise HTTPException(
            status_code=400,
            detail=_error_detail("upload_rejected", str(exc), seq=seq),
        ) from exc
    return JSONResponse(status_code=201, content={"ok": True, "ingest": "multipart", **result})


# --------------------------------------------------------------------------- #
# Preservation orders
# --------------------------------------------------------------------------- #
@app.post("/api/orders", tags=["orders"])
def create_order(payload: OrderCreateRequest) -> JSONResponse:
    """Apply for preservation of anchor +/- 2 segments.

    Business rejections (missing old segments / quota insufficient) return
    409 and write nothing: recording and existing orders keep running.
    Repeating the same ``anchor_seq`` returns the original order (200).
    """
    anchor = payload.anchor_seq
    if anchor is None:
        anchor = store.latest_seq()
        if anchor is None:
            raise HTTPException(
                status_code=409,
                detail=_error_detail(
                    "no_recorded_segment",
                    "no segment has been recorded yet; upload clips first",
                ),
            )
    try:
        order = store.create_order(anchor)
    except InvalidAnchor as exc:
        raise HTTPException(
            status_code=400,
            detail=_error_detail(
                "invalid_anchor",
                str(exc),
                anchor_seq=anchor,
                min_anchor=config.WINDOW_HALF + 1,
            ),
        ) from exc
    except MissingSegments as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "missing_segments",
                str(exc),
                anchor_seq=exc.window[config.WINDOW_HALF],
                window=exc.window,
                missing_seqs=exc.missing_seqs,
                latest_seq=exc.latest_seq,
            ),
        ) from exc
    except QuotaExceeded as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "quota_exceeded",
                str(exc),
                quota_segments=exc.limit,
                used_segments=exc.used,
                window=exc.window,
                new_unique_seqs=exc.new_unique,
                would_use_segments=exc.would_use,
            ),
        ) from exc

    return JSONResponse(status_code=200 if order["replayed"] else 201, content=order)


@app.get("/api/orders", tags=["orders"])
def list_orders() -> dict:
    orders = store.list_orders()
    return {"count": len(orders), "orders": orders}


@app.get("/api/orders/{order_id}", tags=["orders"])
def get_order(order_id: str) -> dict:
    try:
        return store.get_order(order_id)
    except OrderNotFound as exc:
        raise HTTPException(
            status_code=404,
            detail=_error_detail("order_not_found", str(exc), order_id=order_id),
        ) from exc


@app.post("/api/orders/{order_id}/revise", tags=["orders"])
def revise_order(order_id: str, payload: OrderReviseRequest) -> JSONResponse:
    """Correct a wrong anchor on the paper order by replacing its window.

    The order id never changes; afterwards ``GET /api/orders/{id}`` returns
    the new window and subsequent uploads fill pending segments of that new
    window. The new anchor must already be recorded and must not be used as
    another order's anchor. Missing recorded originals, insufficient quota or
    a write failure return 409/404/400 and change nothing: the original order,
    its reservations and every preserved copy stay as they were.
    """
    new_anchor = payload.new_anchor_seq
    try:
        order = store.revise_order(order_id, new_anchor)
    except OrderNotFound as exc:
        raise HTTPException(
            status_code=404,
            detail=_error_detail("order_not_found", str(exc), order_id=order_id),
        ) from exc
    except InvalidAnchor as exc:
        raise HTTPException(
            status_code=400,
            detail=_error_detail(
                "invalid_anchor",
                str(exc),
                anchor_seq=new_anchor,
                min_anchor=config.WINDOW_HALF + 1,
            ),
        ) from exc
    except AnchorNotRecorded as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "anchor_not_recorded",
                str(exc),
                anchor_seq=exc.anchor_seq,
                latest_seq=exc.latest_seq,
            ),
        ) from exc
    except AnchorInUse as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "anchor_in_use",
                str(exc),
                anchor_seq=exc.anchor_seq,
                holder_order_id=exc.holder_order_id,
            ),
        ) from exc
    except MissingSegments as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "missing_segments",
                str(exc),
                anchor_seq=exc.window[config.WINDOW_HALF],
                window=exc.window,
                missing_seqs=exc.missing_seqs,
                latest_seq=exc.latest_seq,
            ),
        ) from exc
    except QuotaExceeded as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "quota_exceeded",
                str(exc),
                quota_segments=exc.limit,
                used_segments=exc.used,
                window=exc.window,
                new_unique_seqs=exc.new_unique,
                would_use_segments=exc.would_use,
            ),
        ) from exc

    return JSONResponse(status_code=200, content=order)


@app.get("/api/orders/{order_id}/download", tags=["orders"])
def download_order(order_id: str) -> FileResponse:
    """Download the five original clips as a STORED zip (+ MANIFEST.json).

    Opens only once all five segments are present in the preserve store.
    """
    try:
        zip_path = store.build_order_zip(order_id)
        order = store.get_order(order_id)
    except OrderNotFound as exc:
        raise HTTPException(
            status_code=404,
            detail=_error_detail("order_not_found", str(exc), order_id=order_id),
        ) from exc
    except OrderNotReady as exc:
        raise HTTPException(
            status_code=409,
            detail=_error_detail(
                "order_not_ready",
                str(exc),
                order_id=order_id,
                pending_seqs=exc.pending_seqs,
            ),
        ) from exc

    return FileResponse(
        zip_path,
        media_type="application/zip",
        filename=f"{order_id}-anchor-{order['anchor_seq']}-segments.zip",
        background=BackgroundTask(lambda p: Path(p).unlink(missing_ok=True), zip_path),
    )
