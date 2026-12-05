#!/usr/bin/env python3
"""End-to-end smoke / acceptance test for the conveyor video preservation API.

Two modes:

1. Self-contained (default): spawns ``uvicorn app.main:app`` on a random local
   port with a fresh temp DATA_DIR and the deterministic demo config
   ``RING_KEEP_SEGMENTS=6`` / ``PRESERVE_QUOTA_SEGMENTS=8``, runs the full
   scenario, then shuts the server down. Only the Python standard library is
   required to run this script; the server interpreter is the project ``.venv``
   if present (override with ``--python``).

       python3 scripts/smoke_test.py

2. Against an already running server (e.g. Docker Compose):

       python3 scripts/smoke_test.py --base-url http://127.0.0.1:8000

   In external mode the script checks that the server's reported config
   matches ``--ring-keep`` / ``--quota`` (defaults 6/8, matching
   docker-compose.yml).

The scenario covers: equal-length uploads, ring rotation (N=6), missing-old
whole-order rejection, happy-path order + idempotent replay, pre-completion
download block, future segments occupying quota, overlap sharing, quota
whole-order rejection with recording continuing, fully-overlapping order at
quota cap with zero extra bytes, post-rotation byte-identical ZIP/raw
retrieval with SHA-256 verification, multipart upload, and 404/400 branches.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
CLIP_SIZE = 64 * 1024  # 64 KiB per segment, equal length


# --------------------------------------------------------------------------- #
# Deterministic clips (same generator as scripts/make_clips.py)
# --------------------------------------------------------------------------- #
def make_clip(seq: int, size: int = CLIP_SIZE) -> bytes:
    marker = f"CLIP|seq={seq:010d}|bytes={size}|\n".encode("ascii")
    body_len = size - len(marker)
    out = bytearray()
    state = (seq * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF or 1
    while len(out) < body_len:
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        out.extend(state.to_bytes(4, "little"))
    return marker + bytes(out[:body_len])


# --------------------------------------------------------------------------- #
# Minimal HTTP client (stdlib only)
# --------------------------------------------------------------------------- #
class Http:
    def __init__(self, base_url: str, timeout: float = 60.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, *, body: bytes | None = None,
                content_type: str | None = None) -> tuple[int, bytes]:
        headers = {}
        if content_type:
            headers["Content-Type"] = content_type
        req = urllib.request.Request(
            f"{self.base}{path}", data=body, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def json(self, method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
        body = None
        ctype = None
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            ctype = "application/json"
        status, raw = self.request(method, path, body=body, content_type=ctype)
        try:
            return status, json.loads(raw.decode("utf-8") or "null")
        except json.JSONDecodeError:
            return status, {"_raw": raw.decode("utf-8", "replace")}

    def upload_raw(self, seq: int, data: bytes) -> tuple[int, dict]:
        status, raw = self.request(
            "PUT", f"/api/segments/{seq}", body=data,
            content_type="application/octet-stream",
        )
        return status, json.loads(raw.decode("utf-8"))

    def upload_multipart(self, seq: int, filename: str, data: bytes) -> tuple[int, dict]:
        boundary = "----vp-smoke-boundary-7f3a9c"
        parts = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="seq"\r\n\r\n{seq}\r\n'
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        tail = f"\r\n--{boundary}--\r\n".encode()
        body = parts + data + tail
        status, raw = self.request(
            "POST", "/api/segments", body=body,
            content_type=f"multipart/form-data; boundary={boundary}",
        )
        return status, json.loads(raw.decode("utf-8"))


def wait_for_health(http: Http, deadline_s: float = 45.0) -> dict:
    deadline = time.time() + deadline_s
    last = b""
    while time.time() < deadline:
        try:
            status, raw = http.request("GET", "/api/health")
            if status == 200:
                return json.loads(raw.decode())
            last = raw
        except (urllib.error.URLError, ConnectionError, OSError) as exc:
            last = str(exc).encode()
        time.sleep(0.5)
    raise RuntimeError(f"server did not become healthy; last response: {last[:500]!r}")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


# --------------------------------------------------------------------------- #
# Test harness
# --------------------------------------------------------------------------- #
class Report:
    def __init__(self) -> None:
        self.checks: list[tuple[str, bool, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> bool:
        self.checks.append((name, bool(cond), detail))
        print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        return bool(cond)

    def fail(self, msg: str) -> None:
        self.checks.append((msg, False, ""))
        print(f"[FAIL] {msg}")

    @property
    def failed(self) -> int:
        return sum(1 for _, ok, _ in self.checks if not ok)


def verify_zip_bytes(zip_bytes: bytes, clips: dict[int, bytes], expected_seqs: list[int],
                      rep: Report, label: str) -> None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        bad = zf.testzip()
        rep.check(f"{label}: zip integrity (testzip)", bad is None, f"bad member={bad}")
        names = set(zf.namelist())
        rep.check(f"{label}: contains MANIFEST.json", "MANIFEST.json" in names)
        manifest = json.loads(zf.read("MANIFEST.json").decode("utf-8"))
        manifest_seqs = [item["seq"] for item in manifest["segments"]]
        rep.check(f"{label}: manifest seqs == {expected_seqs}", manifest_seqs == expected_seqs,
                  f"got {manifest_seqs}")
        member_seqs: list[int] = []
        for item in manifest["segments"]:
            seq = item["seq"]
            member_seqs.append(seq)
            arc = item["file"]
            rep.check(f"{label}: member {arc} exists", arc in names)
            data = zf.read(arc)
            expected = clips[seq]
            rep.check(
                f"{label}: seq {seq} bytes identical to upload",
                data == expected,
                f"len={len(data)} sha={hashlib.sha256(data).hexdigest()[:16]} "
                f"want={hashlib.sha256(expected).hexdigest()[:16]}",
            )
            rep.check(f"{label}: manifest sha256 for seq {seq}",
                      item["sha256"] == hashlib.sha256(expected).hexdigest())
        rep.check(f"{label}: exactly five segment members", len(member_seqs) == 5)


def run_scenario(http: Http, rep: Report, keep: int, quota: int,
                 data_dir: Path | None, clips_dir: Path) -> None:
    size = CLIP_SIZE
    clips = {seq: make_clip(seq, size) for seq in range(1, 22)}
    clips_dir.mkdir(parents=True, exist_ok=True)
    for seq, data in clips.items():
        (clips_dir / f"clip-{seq:010d}.bin").write_bytes(data)

    # 0. health + initial stats ------------------------------------------------
    status, health = http.json("GET", "/api/health")
    rep.check("health 200", status == 200 and health.get("status") == "ok", str(health))

    status, stats = http.json("GET", "/api/stats")
    cfg = stats.get("config", {})
    rep.check("stats config ring_keep == requested",
              cfg.get("ring_keep_segments") == keep, str(cfg))
    rep.check("stats config quota == requested",
              cfg.get("preserve_quota_segments") == quota, str(cfg))
    pres0 = stats.get("preservation", {})
    rep.check("initial quota used is 0", pres0.get("used_segments") == 0, str(pres0))
    rep.check("initial preserved bytes is 0", pres0.get("preserved_bytes_written") == 0)

    # 1. Upload segments 1..12 ------------------------------------------------
    for seq in range(1, 13):
        status, body = http.upload_raw(seq, clips[seq])
        ok = (
            status == 201
            and body.get("ok") is True
            and body.get("sha256") == hashlib.sha256(clips[seq]).hexdigest()
        )
        if not rep.check(f"upload raw seq={seq} -> 201 + sha256", ok,
                         f"status={status} body={str(body)[:200]}"):
            return  # nothing else can be meaningful
    status, latest = http.json("GET", "/api/segments/latest")
    rep.check("latest_seq == 12", status == 200 and latest.get("latest_seq") == 12, str(latest))

    status, stats = http.json("GET", "/api/stats")
    ring = stats["ring"]
    rep.check(f"ring retains exactly {keep} segments after seq 12",
              ring["segments"] == keep and ring["oldest_seq"] == 12 - keep + 1
              and ring["newest_seq"] == 12, str(ring))
    rep.check("ring bytes == keep * clip_size", ring["bytes"] == keep * size, str(ring["bytes"]))

    # 2. Missing-old whole-order rejection (anchor 5 window 3..7; with
    #    keep=6 the ring only holds 7..12, and nothing is preserved yet) ----
    status, body = http.json("POST", "/api/orders", {"anchor_seq": 5})
    detail = body.get("detail", {}) if isinstance(body, dict) else {}
    rep.check("stale anchor with rotated old clips -> 409", status == 409,
              f"status={status} body={str(body)[:300]}")
    rep.check("rejection code missing_segments", detail.get("code") == "missing_segments",
              str(detail))
    rep.check("missing list == [3,4,5,6]", detail.get("missing_seqs") == [3, 4, 5, 6],
              str(detail.get("missing_seqs")))
    rep.check("rejected request echoes window [3..7]", detail.get("window") == [3, 4, 5, 6, 7])

    status, stats = http.json("GET", "/api/stats")
    rep.check("rejected order created nothing (orders_total=0)",
              stats["preservation"]["orders_total"] == 0, str(stats["preservation"]))
    rep.check("rejected order changed quota usage",
              stats["preservation"]["used_segments"] == 0)
    rep.check("rejected order wrote no preserve bytes",
              stats["preservation"]["preserved_bytes_written"] == 0)

    # 3. Happy path: O1 anchored at latest=12 -> window 10..14 ----------------
    status, o1 = http.json("POST", "/api/orders", {"anchor_seq": 12})
    rep.check("create O1 -> 201", status == 201, f"status={status} body={str(o1)[:300]}")
    o1_id = o1.get("id", "")
    rep.check("O1 has ORD id", isinstance(o1_id, str) and o1_id.startswith("ORD-"), o1_id)
    rep.check("O1 not a replay", o1.get("replayed") is False)
    rep.check("O1 window == [10..14]", o1.get("window") == [10, 11, 12, 13, 14],
              str(o1.get("window")))
    rep.check("O1 initially not ready", o1.get("ready") is False and o1.get("status") == "accepted")
    states = {s["seq"]: s for s in o1.get("segments", [])}
    rep.check("O1 old seqs 10/11/12 preserved with matching sha",
              all(states[s]["state"] == "preserved"
                  and states[s]["size"] == size
                  and states[s]["sha256"] == hashlib.sha256(clips[s]).hexdigest()
                  for s in (10, 11, 12)), str(states))
    rep.check("O1 future seqs 13/14 pending but reserved",
              states[13]["state"] == "pending" and states[14]["state"] == "pending",
              str({k: v["state"] for k, v in states.items()}))

    status, stats = http.json("GET", "/api/stats")
    p = stats["preservation"]
    rep.check("quota used == 5 (future 13/14 occupy slots)", p["used_segments"] == 5, str(p))
    rep.check("preserved count == 3", p["preserved_segment_count"] == 3)
    rep.check("extra preservation bytes == 3*size",
              p["preserved_bytes_written"] == 3 * size, str(p["preserved_bytes_written"]))
    rep.check("reserved seqs == [10..14]", p["reserved_unique_seqs"] == [10, 11, 12, 13, 14])

    # 4. Same-number resubmit returns the original order --------------------
    status, replay = http.json("POST", "/api/orders", {"anchor_seq": 12})
    rep.check("resubmit same anchor -> 200", status == 200, f"status={status}")
    rep.check("resubmit returns original order id", replay.get("id") == o1_id,
              f"id={replay.get('id')} (original {o1_id})")
    rep.check("resubmit flagged replayed", replay.get("replayed") is True)
    status, fetched = http.json("GET", f"/api/orders/{o1_id}")
    rep.check("GET order by id 200 and same anchor",
              status == 200 and fetched.get("anchor_seq") == 12)

    # 5. Download locked until all five preserved ---------------------------
    status, raw = http.request("GET", f"/api/orders/{o1_id}/download")
    rep.check("download before complete -> 409", status == 409, f"status={status}")
    err = json.loads(raw.decode())["detail"]
    rep.check("lock code order_not_ready with pending [13,14]",
              err.get("code") == "order_not_ready" and err.get("pending_seqs") == [13, 14],
              str(err))

    # 6. Ingest the two future segments; fan-out copies complete O1 ---------
    status, body13 = http.upload_raw(13, clips[13])
    rep.check("upload 13 -> 201 and fan-out copy",
              status == 201 and body13.get("copied_to_preserve") == [13],
              f"status={status} {str(body13)[:200]}")
    status, o1b = http.json("GET", f"/api/orders/{o1_id}")
    rep.check("O1 still waiting on 14",
              o1b.get("ready") is False and o1b.get("pending_seqs") == [14])

    status, body14 = http.upload_raw(14, clips[14])
    rep.check("upload 14 -> 201 and fan-out copy",
              status == 201 and body14.get("copied_to_preserve") == [14],
              f"status={status} {str(body14)[:200]}")
    status, o1c = http.json("GET", f"/api/orders/{o1_id}")
    rep.check("O1 complete after 5/5",
              status == 200 and o1c.get("ready") is True and o1c.get("status") == "complete"
              and bool(o1c.get("completed_at")), str(o1c)[:300])
    status, stats = http.json("GET", "/api/stats")
    p = stats["preservation"]
    rep.check("after O1 complete: preserved count 5 / bytes 5*size",
              p["preserved_segment_count"] == 5 and p["preserved_bytes_written"] == 5 * size,
              str(p))

    # 7. One more segment then overlapping O2 at latest=15 ------------------
    status, b15 = http.upload_raw(15, clips[15])
    rep.check("upload 15 -> 201", status == 201, f"status={status}")
    status, o2 = http.json("POST", "/api/orders", {"anchor_seq": 15})
    rep.check("create overlapping O2 anchor=15 -> 201", status == 201,
              f"status={status} body={str(o2)[:300]}")
    o2_id = o2.get("id", "")
    rep.check("O2 window == [13..17] (overlaps O1 on 13/14)",
              o2.get("window") == [13, 14, 15, 16, 17], str(o2.get("window")))
    states2 = {s["seq"]: s for s in o2.get("segments", [])}
    rep.check("O2 shares 13/14 preserve copies; 15 copied at acceptance",
              all(states2[s]["state"] == "preserved" for s in (13, 14, 15))
              and states2[16]["state"] == "pending" and states2[17]["state"] == "pending",
              str({k: v["state"] for k, v in states2.items()}))
    status, replay2 = http.json("POST", "/api/orders", {"anchor_seq": 15})
    rep.check("O2 same-number resubmit returns original",
              status == 200 and replay2.get("id") == o2_id and replay2.get("replayed") is True)

    status, stats = http.json("GET", "/api/stats")
    p = stats["preservation"]
    rep.check("overlap union uses 8 unique seqs [10..17]",
              p["used_segments"] == 8 and p["reserved_unique_seqs"] == list(range(10, 18)),
              str(p))
    rep.check("shared segments add no bytes: 6 preserved files / 6*size bytes",
              p["preserved_segment_count"] == 6 and p["preserved_bytes_written"] == 6 * size,
              str(p))

    # 8. Finish O2's future segments ---------------------------------------
    for seq in (16, 17):
        status, body = http.upload_raw(seq, clips[seq])
        rep.check(f"upload {seq} fans out to O2",
                  status == 201 and body.get("copied_to_preserve") == [seq],
                  f"status={status} {str(body)[:160]}")
    status, o2done = http.json("GET", f"/api/orders/{o2_id}")
    rep.check("O2 complete", o2done.get("ready") is True and o2done.get("status") == "complete")
    status, stats = http.json("GET", "/api/stats")
    p = stats["preservation"]
    rep.check("quota full: used=8/8 remaining=0; bytes=8*size",
              p["used_segments"] == 8 and p["remaining_segments"] == 0
              and p["preserved_bytes_written"] == 8 * size and p["preserved_segment_count"] == 8,
              str(p))

    # 9. Rotate more; quota-exceeded order rejected in full -----------------
    status, b18 = http.upload_raw(18, clips[18])
    rep.check("upload 18 rotates seq 12 out of ring",
              status == 201 and 12 in b18.get("evicted_seqs", []),
              f"evicted={b18.get('evicted_seqs')}")
    status, body = http.json("POST", "/api/orders", {"anchor_seq": 18})
    detail = body.get("detail", {})
    rep.check("O3 beyond quota -> 409", status == 409, f"status={status} {str(body)[:200]}")
    rep.check("quota code and accounting",
              detail.get("code") == "quota_exceeded"
              and detail.get("quota_segments") == quota
              and detail.get("used_segments") == 8
              and detail.get("new_unique_seqs") == [18, 19, 20]
              and detail.get("would_use_segments") == 11,
              str(detail))

    status, orders = http.json("GET", "/api/orders")
    anchors = [o["anchor_seq"] for o in orders.get("orders", [])]
    rep.check("rejected O3 not listed; only anchors 12,15", anchors == [12, 15], str(anchors))
    status, stats = http.json("GET", "/api/stats")
    rep.check("quota usage unchanged after rejection",
              stats["preservation"]["used_segments"] == 8
              and stats["preservation"]["orders_total"] == 2)

    # 10. Recording and accepted orders continue after rejection -------------
    for seq in (19, 20):
        status, body = http.upload_raw(seq, clips[seq])
        rep.check(f"recording continues after quota rejection: upload {seq} 201",
                  status == 201 and body.get("ok") is True, f"status={status}")
    status, stats = http.json("GET", "/api/stats")
    ring = stats["ring"]
    rep.check("ring now holds 15..20 (N=6)",
              ring["segments"] == 6 and ring["oldest_seq"] == 15 and ring["newest_seq"] == 20,
              str(ring))

    # 11. Fully overlapping O4 at cap: accepted, shares everything, 0 bytes
    status, o4 = http.json("POST", "/api/orders", {"anchor_seq": 14})
    rep.check("fully-overlapping O4 accepted at quota cap -> 201", status == 201,
              f"status={status} body={str(o4)[:300]}")
    o4_id = o4.get("id", "")
    rep.check("O4 window [12..16] and immediately complete",
              o4.get("window") == [12, 13, 14, 15, 16]
              and o4.get("ready") is True and o4.get("status") == "complete",
              str({k: o4.get(k) for k in ("window", "ready", "status")}))
    status, replay4 = http.json("POST", "/api/orders", {"anchor_seq": 14})
    rep.check("O4 replay returns same order",
              status == 200 and replay4.get("id") == o4_id and replay4.get("replayed") is True)
    status, stats = http.json("GET", "/api/stats")
    p = stats["preservation"]
    rep.check("O4 adds no quota slots (used stays 8)", p["used_segments"] == 8, str(p))
    rep.check("O4 adds no preservation bytes (still 8*size)",
              p["preserved_bytes_written"] == 8 * size, str(p))
    rep.check("orders total=3 complete=3",
              p["orders_total"] == 3 and p["orders_complete"] == 3, str(p))

    # 12. Post-rotation retrieval of O1's original bytes via ZIP -------------
    status, zip_bytes = http.request("GET", f"/api/orders/{o1_id}/download")
    rep.check("O1 download 200 after all its seqs left the ring", status == 200,
              f"status={status} len={len(zip_bytes)}")
    if status == 200:
        verify_zip_bytes(zip_bytes, clips, [10, 11, 12, 13, 14], rep, "O1-zip")

    status, zip4 = http.request("GET", f"/api/orders/{o4_id}/download")
    rep.check("O4 download 200", status == 200, f"status={status}")
    if status == 200:
        verify_zip_bytes(zip4, clips, [12, 13, 14, 15, 16], rep, "O4-zip")

    # 13. Raw byte endpoint: preserved-after-rotation, ring, and gone --------
    status, raw10 = http.request("GET", "/api/segments/10/raw")
    rep.check("raw seq10 (rotated out, preserved) returns exact bytes",
              status == 200 and raw10 == clips[10], f"status={status}")
    status, raw20 = http.request("GET", "/api/segments/20/raw")
    rep.check("raw seq20 (still in ring) returns exact bytes",
              status == 200 and raw20 == clips[20], f"status={status}")
    status, _ = http.request("GET", "/api/segments/9/raw")
    rep.check("raw seq9 (rotated, never preserved) -> 404", status == 404, f"status={status}")

    # 14. Multipart upload path ----------------------------------------------
    status, mp = http.upload_multipart(21, "clip-000000000021.bin", clips[21])
    rep.check("multipart upload seq21 -> 201",
              status == 201 and mp.get("ingest") == "multipart" and mp.get("sha256")
              == hashlib.sha256(clips[21]).hexdigest(), f"status={status} {str(mp)[:200]}")
    status, raw21 = http.request("GET", "/api/segments/21/raw")
    rep.check("multipart seq21 bytes retrievable and identical",
              status == 200 and raw21 == clips[21], f"status={status}")

    # 15. Error branches -----------------------------------------------------
    status, body = http.json("POST", "/api/orders", {"anchor_seq": 1})
    rep.check("anchor=1 (cannot cover -2) -> 400 invalid_anchor",
              status == 400 and body.get("detail", {}).get("code") == "invalid_anchor",
              f"status={status} {str(body)[:200]}")
    status, _ = http.json("POST", "/api/orders", {"anchor_seq": 0})
    rep.check("anchor=0 rejected by validation (400/422)", status in (400, 422), f"status={status}")
    status, _ = http.json("GET", "/api/orders/ORD-DOES-NOT-EXIST")
    rep.check("unknown order -> 404", status == 404)
    status, _ = http.request("GET", "/api/orders/ORD-DOES-NOT-EXIST/download")
    rep.check("unknown order download -> 404", status == 404)

    # 16. Final stats + on-disk layout (spawn mode only) --------------------
    status, stats = http.json("GET", "/api/stats")
    p = stats["preservation"]
    print("\n--- final /api/stats preservation block ---")
    print(json.dumps(p, indent=2, ensure_ascii=False))
    rep.check("final used unique seqs == 8", p["used_segments"] == 8)
    rep.check("final extra bytes == 8*clip_size", p["preserved_bytes_written"] == 8 * size)

    if data_dir is not None:
        ring_files = sorted((data_dir / "ring").glob("seg-*.bin"))
        pres_files = sorted((data_dir / "preserve").glob("seg-*.bin"))
        leftovers = list((data_dir / "tmp").glob("*")) + list(
            (data_dir / "preserve").glob(".copy-*.tmp")
        )
        rep.check("disk: ring has exactly 6 segment files", len(ring_files) == keep,
                  f"{[p.name for p in ring_files]}")
        rep.check("disk: preserve has exactly 8 unique segment files (10..17)",
                  len(pres_files) == 8
                  and [p.name for p in pres_files] == [f"seg-{s:012d}.bin" for s in range(10, 18)],
                  f"{[p.name for p in pres_files]}")
        rep.check("disk: no temp/partial files left behind", leftovers == [], str(leftovers))
        # Byte-level cross-check of every preserved file on disk.
        disk_ok = all(
            (data_dir / "preserve" / f"seg-{s:012d}.bin").read_bytes() == clips[s]
            for s in range(10, 18)
        )
        rep.check("disk: all preserved files byte-identical to uploads", disk_ok)


# --------------------------------------------------------------------------- #
# Server lifecycle for self-contained mode
# --------------------------------------------------------------------------- #
def spawn_server(args, run_dir: Path) -> tuple[subprocess.Popen, Path, Http]:
    data_dir = run_dir / "data"
    data_dir.mkdir(parents=True)
    log_path = run_dir / "server.log"
    port = args.port or free_port()
    python = args.python
    if python is None:
        venv_py = REPO_ROOT / ".venv" / "bin" / "python"
        python = str(venv_py) if venv_py.exists() else sys.executable
    env = os.environ.copy()
    env.update(
        {
            "DATA_DIR": str(data_dir),
            "RING_KEEP_SEGMENTS": str(args.ring_keep),
            "PRESERVE_QUOTA_SEGMENTS": str(args.quota),
            "APP_HOST": "127.0.0.1",
            "APP_PORT": str(port),
            "PYTHONUNBUFFERED": "1",
        }
    )
    log_fh = log_path.open("wb")
    proc = subprocess.Popen(
        [python, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(REPO_ROOT), env=env, stdout=log_fh, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    base = f"http://127.0.0.1:{port}"
    http = Http(base)
    try:
        wait_for_health(http)
    except Exception:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log_fh.close()
        print(log_path.read_text(errors="replace")[-4000:])
        raise
    print(f"[info] spawned server {base} (python={python}, data={data_dir}, log={log_path})")
    return proc, data_dir, http


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default=None,
                        help="test an existing server instead of spawning one")
    parser.add_argument("--port", type=int, default=0, help="port for spawned server (0=free)")
    parser.add_argument("--python", default=None, help="python interpreter for spawned uvicorn")
    parser.add_argument("--ring-keep", type=int, default=6)
    parser.add_argument("--quota", type=int, default=8)
    parser.add_argument("--clips-dir", default=None)
    parser.add_argument("--keep-data", action="store_true",
                        help="keep the temp run directory after a successful run")
    args = parser.parse_args()

    rep = Report()
    run_dir: Path | None = None
    proc: subprocess.Popen | None = None
    data_dir: Path | None = None

    try:
        if args.base_url:
            http = Http(args.base_url)
            print(f"[info] external mode: {args.base_url}")
            wait_for_health(http)
            clips_dir = Path(args.clips_dir) if args.clips_dir else Path(
                tempfile.mkdtemp(prefix="vp-smoke-clips-")
            )
        else:
            run_dir = Path(tempfile.mkdtemp(prefix="vp-smoke-run-"))
            clips_dir = Path(args.clips_dir) if args.clips_dir else run_dir / "clips"
            proc, data_dir, http = spawn_server(args, run_dir)

        run_scenario(http, rep, args.ring_keep, args.quota, data_dir, clips_dir)
    except Exception as exc:  # noqa: BLE001 - report any harness failure
        rep.fail(f"harness error: {type(exc).__name__}: {exc}")
        if run_dir is not None:
            print(f"[info] run directory retained at {run_dir}")
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)

    total = len(rep.checks)
    failed = rep.failed
    print("\n" + "=" * 72)
    print(f"SMOKE RESULT: {total - failed}/{total} checks passed, {failed} failed")
    if failed == 0:
        print("ALL KEY OPERATIONS VERIFIED")
    else:
        print("FAILURES PRESENT — see [FAIL] lines above")
        if run_dir is not None and not args.keep_data:
            print(f"[info] run artifacts retained at {run_dir} for inspection")
    print("=" * 72)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
