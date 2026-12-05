#!/usr/bin/env python3
"""HTTP-level check of download gating across an anchor revision.

Drives a real server (default http://127.0.0.1:8001, demo profile N=6/quota 8)
with only the stdlib. Scenario:

  * build one complete order and start a packaging download (we hold the
    server-side pins only for the duration of the request, so the observable
    guarantee here is the readiness gate and new-window ZIP);
  * revise the order to a window with a pending future segment;
  * a download started AFTER the revision is refused with 409 order_not_ready
    until that segment is ingested, then returns the NEW window's originals.
"""
from __future__ import annotations

import hashlib
import io
import json
import sys
import urllib.error
import urllib.request
import zipfile

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8001"
SIZE = 64 * 1024


def make_clip(seq: int, size: int = SIZE) -> bytes:
    marker = f"CLIP|seq={seq:010d}|bytes={size}|\n".encode("ascii")
    out = bytearray()
    state = (seq * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF or 1
    while len(out) < size - len(marker):
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        out.extend(state.to_bytes(4, "little"))
    return marker + bytes(out[: size - len(marker)])


def call(method: str, path: str, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode() or "null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "null")


def upload(seq: int, body: bytes):
    req = urllib.request.Request(
        f"{BASE}/api/segments/{seq}", data=body, method="PUT",
        headers={"Content-Type": "application/octet-stream"},
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status, json.loads(r.read().decode())


def download(oid: str):
    try:
        with urllib.request.urlopen(f"{BASE}/api/orders/{oid}/download", timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "null")


fails = 0


def check(name, cond, detail=""):
    global fails
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        fails += 1


clips = {s: make_clip(s) for s in range(1, 20)}
for s in range(1, 13):
    st, _ = upload(s, clips[s])
    assert st == 201

st, order = call("POST", "/api/orders", {"anchor_seq": 12})   # [10..14]
oid = order["id"]
assert st == 201
for s in (13, 14):
    upload(s, clips[s])
st, ready = call("GET", f"/api/orders/{oid}")
check("order complete before revision", ready["ready"] is True)

# Advance the recording (ring rotates) so anchors 16/17 are recorded.
for s in (15, 16, 17, 18):
    st, _ = upload(s, clips[s])
    assert st == 201

# A download before revision returns the old window.
st, blob = download(oid)
check("download old window -> 200", st == 200, str(st))
with zipfile.ZipFile(io.BytesIO(blob)) as zf:
    manifest = json.loads(zf.read("MANIFEST.json"))
    check("old ZIP seqs [10..14]", [i["seq"] for i in manifest["segments"]] == [10, 11, 12, 13, 14])

# Revise to anchor 16 -> window [14..18]; 15..18 available, nothing pending
# here (all in ring), so it is immediately complete and a fresh download is
# the NEW window. Then revise again to anchor 17 -> [15..19] with 19 pending.
st, rev1 = call("POST", f"/api/orders/{oid}/revise", {"new_anchor_seq": 16})
check("revise to 16 -> 200", st == 200 and rev1["window"] == [14, 15, 16, 17, 18], str(st))
check("revision reclaimed orphan seqs [10,11,12,13]", rev1["reclaimed_seqs"] == [10, 11, 12, 13],
      str(rev1["reclaimed_seqs"]))

st, rev2 = call("POST", f"/api/orders/{oid}/revise", {"new_anchor_seq": 17})
check("revise to 17 -> 200 with 19 pending", st == 200 and rev2["pending_seqs"] == [19])

# Download started AFTER the revision is gated on the NEW window.
st, err = download(oid)
check("post-revision download blocked -> 409 order_not_ready",
      st == 409 and err["detail"]["code"] == "order_not_ready"
      and err["detail"]["pending_seqs"] == [19], f"{st} {err}")

# Ingest the missing segment via the normal upload path (fills NEW window).
st, up = upload(19, clips[19])
check("upload 19 fanned out to revised window", up["copied_to_preserve"] == [19], str(up))

st, after = call("GET", f"/api/orders/{oid}")
check("revised order now complete", after["ready"] is True and after["window"] == [15, 16, 17, 18, 19])

st, blob = download(oid)
check("post-revision download -> 200", st == 200, str(st))
with zipfile.ZipFile(io.BytesIO(blob)) as zf:
    manifest = json.loads(zf.read("MANIFEST.json"))
    seqs = [i["seq"] for i in manifest["segments"]]
    check("new ZIP seqs [15..19]", seqs == [15, 16, 17, 18, 19], str(seqs))
    byte_ok = all(zf.read(f"segments/seg-{s:012d}.bin") == clips[s] for s in seqs)
    check("new ZIP bytes identical to uploads", byte_ok)

# Orphaned old copies really are gone from both disk-facing endpoints.
for gone in (10, 11):
    st, _ = call("GET", f"/api/segments/{gone}")
    meta = _
    check(f"reclaimed seq {gone} no longer has available bytes",
          meta.get("available_bytes") is False and meta.get("preserved") is False, str(meta))

print(f"\nHTTP PIN/GATE TEST: {'ALL PASS' if fails == 0 else str(fails) + ' FAILED'}")
sys.exit(1 if fails else 0)
