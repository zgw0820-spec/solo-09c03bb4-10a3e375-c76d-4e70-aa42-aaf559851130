#!/usr/bin/env python3
"""In-process acceptance tests for the anchor-revision (window replacement)
feature of the conveyor video preservation service.

The HTTP smoke suite (scripts/smoke_test.py) drives the public API end to end;
this script drives ``ArchiveStore`` directly inside one process so that the
on-disk state can be arranged precisely. It covers, against isolated temp
DATA_DIRs with the demo profile (ring N=6, quota 8, window +/-2):

  T1 successful revision at the quota cap:
       - order id stays the same, audit row records old/new anchor + windows
       - quota is the distinct-segment union of ALL orders after the swap
         (not-yet-recorded segments count too)
       - preservation copies no longer referenced by any order are reclaimed
       - uploads arriving AFTER the revision fill the NEW window (fan-out)
       - the order is fetched by its ORIGINAL id and shows the new window
       - ZIP download returns the new window's exact original bytes
  T2 in-flight download pinning:
       - a packaging download pins its five backing copies; revision-time
         garbage collection skips pinned files (old window still served)
       - once the pin is released, a later revision reclaims them
  T3 every rejection path rolls back in full (order, reservations, quota
       accounting, preserved files, audit table all untouched):
       anchor_not_recorded / anchor_in_use / quota_exceeded / missing_segments
       / invalid_anchor / unknown order / simulated write failure

Only the Python standard library plus the project's own ``app`` package are
needed. Run:

    .venv/bin/python scripts/revision_store_test.py
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

# Isolated DATA_DIR *before* importing the app modules.
RUN_DIR = Path(tempfile.mkdtemp(prefix="vp-revision-test-"))
os.environ.update(
    {
        "DATA_DIR": str(RUN_DIR / "data"),
        "RING_KEEP_SEGMENTS": "6",
        "PRESERVE_QUOTA_SEGMENTS": "8",
        "WINDOW_HALF": "2",
    }
)

from app import config  # noqa: E402
from app.storage import (  # noqa: E402
    AnchorInUse,
    AnchorNotRecorded,
    ArchiveStore,
    InvalidAnchor,
    MissingSegments,
    OrderNotFound,
    QuotaExceeded,
    StoreError,
    segment_filename,
)

CLIP_SIZE = 64 * 1024


def make_clip(seq: int, size: int = CLIP_SIZE) -> bytes:
    """Same deterministic generator as scripts/make_clips.py."""
    marker = f"CLIP|seq={seq:010d}|bytes={size}|\n".encode("ascii")
    body_len = size - len(marker)
    out = bytearray()
    state = (seq * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF or 1
    while len(out) < body_len:
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        out.extend(state.to_bytes(4, "little"))
    return marker + bytes(out[:body_len])


class Report:
    def __init__(self) -> None:
        self.checks: list[tuple[str, bool, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> bool:
        self.checks.append((name, bool(cond), detail))
        print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        return bool(cond)

    @property
    def failed(self) -> int:
        return sum(1 for _, ok, _ in self.checks if not ok)


def upload(store: ArchiveStore, clips: dict[int, bytes], seq: int) -> dict:
    tmp = config.TMP_DIR / f"upload-{seq}.part"
    tmp.write_bytes(clips[seq])
    return store.commit_upload(seq, tmp, len(clips[seq]),
                               hashlib.sha256(clips[seq]).hexdigest())


def snapshot_state(store: ArchiveStore) -> tuple:
    """Everything a failed revision must leave untouched."""
    stats = store.stats()["preservation"]
    rows = store.conn.execute(
        "SELECT order_id, seq, offset_ FROM order_segments ORDER BY order_id, offset_"
    ).fetchall()
    segments = [(r["order_id"], r["seq"], r["offset_"]) for r in rows]
    revisions = store.conn.execute(
        "SELECT order_id, revision_no, previous_anchor, new_anchor FROM order_revisions "
        "ORDER BY order_id, revision_no"
    ).fetchall()
    rev_rows = [tuple(r) for r in revisions]
    preserve_files = sorted(p.name for p in config.PRESERVE_DIR.glob("seg-*.bin"))
    return (
        stats["used_segments"],
        stats["preserved_segment_count"],
        stats["preserved_bytes_written"],
        segments,
        rev_rows,
        preserve_files,
    )


def test_happy_path(rep: Report) -> None:
    print("\n=== T1: successful revision, GC, audit, fan-out into new window ===")
    store = ArchiveStore()
    clips = {seq: make_clip(seq) for seq in range(1, 20)}

    for seq in range(1, 13):
        upload(store, clips, seq)

    o1 = store.create_order(12)   # window [10..14]
    o2 = store.create_order(11)   # window [9..13]; union [9..14] = 6
    rep.check("T1 setup: two orders, union quota 6",
              store.stats()["preservation"]["used_segments"] == 6)

    # Future segments 13/14 arrive; upload hook fans them out to the orders.
    r13 = upload(store, clips, 13)
    rep.check("T1 upload 13 fans out to waiting orders", r13["copied_to_preserve"] == [13])
    upload(store, clips, 14)
    rep.check("T1 O1 complete once its five seqs are preserved",
              store.get_order(o1["id"])["ready"] is True)

    # Revise O1 anchor 12 -> 14 (window [12..16], 15/16 still unrecorded).
    rev1 = store.revise_order(o1["id"], 14)
    rep.check("T1 revision 12->14 accepted, same order id",
              rev1["id"] == o1["id"] and rev1["anchor_seq"] == 14
              and rev1["window"] == [12, 13, 14, 15, 16], str(rev1["window"]))
    rep.check("T1 response carries previous anchor/window + audit number",
              rev1["previous_anchor_seq"] == 12
              and rev1["previous_window"] == [10, 11, 12, 13, 14]
              and len(rev1["revisions"]) == 1 and rev1["revisions"][0]["revision_no"] == 1)
    rep.check("T1 future seqs 15/16 pending but already occupying quota",
              rev1["pending_seqs"] == [15, 16]
              and store.stats()["preservation"]["used_segments"] == 8)  # [9..16]
    rep.check("T1 GET by original order id now shows the new window",
              store.get_order(o1["id"])["window"] == [12, 13, 14, 15, 16])

    # Revise O2 anchor 11 -> 13 (window [11..15]); seqs 9/10 lose their only
    # referencing order and must be reclaimed.
    rev2 = store.revise_order(o2["id"], 13)
    rep.check("T1 revision of O2 accepted, its id also stable",
              rev2["id"] == o2["id"] and rev2["window"] == [11, 12, 13, 14, 15])
    rep.check("T1 orphaned preservation copies 9/10 reclaimed",
              rev2["reclaimed_seqs"] == [9, 10], str(rev2["reclaimed_seqs"]))
    gone = [not (config.PRESERVE_DIR / segment_filename(s)).is_file() for s in (9, 10)]
    rep.check("T1 reclaimed files physically removed", all(gone))
    rep.check("T1 quota after second swap = 6 distinct seqs [11..16]",
              store.stats()["preservation"]["used_segments"] == 6
              and store.stats()["preservation"]["reserved_unique_seqs"] == list(range(11, 17)))

    # Uploads AFTER the revision fill the NEW window (15/16 pending on O1).
    r15 = upload(store, clips, 15)
    rep.check("T1 post-revision upload 15 copied for new window",
              r15["copied_to_preserve"] == [15])
    r16 = upload(store, clips, 16)
    rep.check("T1 post-revision upload 16 completes revised O1",
              r16["copied_to_preserve"] == [16]
              and store.get_order(o1["id"])["ready"] is True
              and store.get_order(o1["id"])["status"] == "complete")

    detail = store.get_order(o1["id"])
    rep.check("T1 audit trail on order detail",
              [r["new_anchor_seq"] for r in detail["revisions"]] == [14]
              and detail["revisions"][0]["previous_window"] == [10, 11, 12, 13, 14]
              and detail["revisions"][0]["new_window"] == [12, 13, 14, 15, 16])

    # ZIP of the revised order contains exactly the new window's originals.
    zip_path = store.build_order_zip(o1["id"])
    try:
        with zipfile.ZipFile(zip_path) as zf:
            names = set(zf.namelist())
            manifest = json.loads(zf.read("MANIFEST.json").decode())
            manifest_seqs = [item["seq"] for item in manifest["segments"]]
            rep.check("T1 revised ZIP manifest seqs == new window",
                      manifest_seqs == [12, 13, 14, 15, 16], str(manifest_seqs))
            ok = all(
                zf.read(f"segments/{segment_filename(seq)}") == clips[seq]
                and hashlib.sha256(clips[seq]).hexdigest()
                == next(i["sha256"] for i in manifest["segments"] if i["seq"] == seq)
                for seq in manifest_seqs
            )
            rep.check("T1 revised ZIP bytes identical to uploads", ok)
            rep.check("T1 ZIP contains MANIFEST.json", "MANIFEST.json" in names)
    finally:
        zip_path.unlink(missing_ok=True)

    store.close()


def test_download_pin(rep: Report) -> None:
    print("\n=== T2: in-flight download keeps old copies; GC skips pinned files ===")
    data_dir = RUN_DIR / "data-t2"
    data_dir.mkdir(parents=True, exist_ok=True)
    config.DATA_DIR = data_dir
    config.RING_DIR = data_dir / "ring"
    config.PRESERVE_DIR = data_dir / "preserve"
    config.TMP_DIR = data_dir / "tmp"
    config.DB_PATH = data_dir / "state.db"
    for path in (config.RING_DIR, config.PRESERVE_DIR, config.TMP_DIR):
        path.mkdir(parents=True, exist_ok=True)

    store = ArchiveStore()
    clips = {seq: make_clip(seq, 1000 + seq) for seq in range(1, 18)}

    for seq in range(1, 15):
        upload(store, clips, seq)

    order_a = store.create_order(12)   # [10..14], complete (10..14 all in ring)
    order_b = store.create_order(13)   # [11..15], 15 pending
    rep.check("T2 setup: A complete, B waiting on 15",
              store.get_order(order_a["id"])["ready"] is True
              and store.get_order(order_b["id"])["pending_seqs"] == [15])

    # A download of A starts: snapshot the old window and pin its five copies.
    pinned_files = store.order_preserved_files(order_a["id"])
    pinned_paths = [f["path"] for f in pinned_files]
    rep.check("T2 download registered five pins",
              all(store._path_is_pinned_locked(p) for p in pinned_paths))
    zip_path = _make_zip(pinned_files, order_a["id"])
    try:
        with zipfile.ZipFile(zip_path) as zf:
            seqs = sorted(
                int(n.split("seg-")[1].split(".bin")[0])
                for n in zf.namelist()
                if n.endswith(".bin")
            )
        rep.check("T2 pinned snapshot packages the OLD window [10..14]",
                  seqs == [10, 11, 12, 13, 14], str(seqs))
    finally:
        zip_path.unlink(missing_ok=True)

    # Revise A 12 -> 14 (new window [12..16]) while the download pin is held.
    rev = store.revise_order(order_a["id"], 14)
    rep.check("T2 revision succeeds with download in flight",
              rev["window"] == [12, 13, 14, 15, 16])
    orphan10 = config.PRESERVE_DIR / segment_filename(10)
    rep.check("T2 pinned orphan seq 10 NOT reclaimed while download active",
              orphan10.is_file() and rev["reclaimed_seqs"] == [],
              str(rev["reclaimed_seqs"]))
    rep.check("T2 pinned old copy still reads exact original bytes",
              orphan10.read_bytes() == clips[10])

    # Release the download; the next revision's GC can reclaim the orphan.
    # B moves 13 -> 15 (window [13..17]); 15 is in the ring and not another
    # order's anchor. After this swap nothing references seqs 10/11.
    store.release_download_files(pinned_files)
    rep.check("T2 pins released", not any(store._path_is_pinned_locked(p)
                                          for p in pinned_paths))
    upload(store, clips, 15)
    rev2 = store.revise_order(order_b["id"], 15)   # B: [11..15] -> [13..17]
    rep.check("T2 after release, GC reclaims seq 10 and 11",
              rev2["reclaimed_seqs"] == [10, 11], str(rev2["reclaimed_seqs"]))
    rep.check("T2 reclaimed files now physically gone",
              not orphan10.is_file()
              and not (config.PRESERVE_DIR / segment_filename(11)).is_file())

    # A download started AFTER the revision is gated on the NEW window:
    # seq 15 was just uploaded and fanned out, so A now waits on 16 only.
    from app.storage import OrderNotReady
    try:
        store.order_preserved_files(order_a["id"])
        rep.check("T2 post-revision download blocked while new window incomplete", False)
    except OrderNotReady as exc:
        rep.check("T2 post-revision download blocked while new window incomplete",
                  exc.pending_seqs == [16], str(exc.pending_seqs))

    store.close()


def _make_zip(files: list[dict], order_id: str) -> Path:
    """Test helper mirroring build_order_zip's packaging for pinned files."""
    import zipfile
    fd, name = tempfile.mkstemp(prefix=f"pin-{order_id}-", suffix=".zip",
                                dir=str(config.TMP_DIR))
    os.close(fd)
    path = Path(name)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_STORED) as zf:
        for item in files:
            zf.write(item["path"], arcname=item["arcname"])
        zf.writestr("MANIFEST.json", json.dumps({"order_id": order_id}).encode())
    return path


def test_rollback_branches(rep: Report) -> None:
    print("\n=== T3: every rejection rolls back in full (nothing is written) ===")
    data_dir = RUN_DIR / "data-t3"
    data_dir.mkdir(parents=True, exist_ok=True)
    config.DATA_DIR = data_dir
    config.RING_DIR = data_dir / "ring"
    config.PRESERVE_DIR = data_dir / "preserve"
    config.TMP_DIR = data_dir / "tmp"
    config.DB_PATH = data_dir / "state.db"
    for path in (config.RING_DIR, config.PRESERVE_DIR, config.TMP_DIR):
        path.mkdir(parents=True, exist_ok=True)

    store = ArchiveStore()
    clips = {seq: make_clip(seq, 2000 + seq) for seq in range(1, 16)}
    for seq in range(1, 11):
        upload(store, clips, seq)

    order = store.create_order(8)     # [6..10]
    rep.check("T3 setup order anchor 8 window [6..10]",
              order["window"] == [6, 7, 8, 9, 10])
    before = snapshot_state(store)

    def assert_unchanged(label: str) -> None:
        rep.check(f"T3 state unchanged after {label}", snapshot_state(store) == before)
        d = store.get_order(order["id"])
        rep.check(f"T3 order still anchor 8 / window [6..10] after {label}",
                  d["anchor_seq"] == 8 and d["window"] == [6, 7, 8, 9, 10])

    # anchor_not_recorded
    try:
        store.revise_order(order["id"], 12)
        rep.check("T3 unrecorded anchor rejected", False)
    except AnchorNotRecorded as exc:
        rep.check("T3 unrecorded anchor -> AnchorNotRecorded (latest=10)",
                  exc.anchor_seq == 12 and exc.latest_seq == 10)
    assert_unchanged("anchor_not_recorded")

    # invalid anchor
    try:
        store.revise_order(order["id"], 1)
        rep.check("T3 anchor < half+1 -> InvalidAnchor", False)
    except InvalidAnchor:
        rep.check("T3 anchor < half+1 -> InvalidAnchor", True)
    assert_unchanged("invalid_anchor")

    # unknown order
    try:
        store.revise_order("ORD-NOPE", 9)
        rep.check("T3 unknown order id -> OrderNotFound", False)
    except OrderNotFound:
        rep.check("T3 unknown order id -> OrderNotFound", True)

    # anchor_in_use: second order at anchor 9 ([7..11], 11 future).
    # Re-baseline here: this accepted order legitimately changes quota state;
    # every subsequent REJECTED revision must leave the new baseline intact.
    other = store.create_order(9)
    before = snapshot_state(store)
    try:
        store.revise_order(order["id"], 9)
        rep.check("T3 anchor used by another order -> AnchorInUse", False)
    except AnchorInUse as exc:
        rep.check("T3 anchor used by another order -> AnchorInUse with holder id",
                  exc.holder_order_id == other["id"])
    assert_unchanged("anchor_in_use")

    # quota_exceeded: record through 13 (ring [8..13]), jump order to 13.
    # The uploads legitimately fan pending segments out, so re-baseline right
    # before the rejected revision (only that rejection must change nothing).
    for seq in range(11, 14):
        upload(store, clips, seq)
    before = snapshot_state(store)
    try:
        store.revise_order(order["id"], 13)   # [11..15] vs other [7..11] -> [7..15] = 9
        rep.check("T3 union 9 > quota 8 -> QuotaExceeded", False)
    except QuotaExceeded as exc:
        rep.check("T3 union 9 > quota 8 -> QuotaExceeded",
                  exc.would_use == 9 and exc.limit == 8, str((exc.would_use, exc.limit)))
    assert_unchanged("quota_exceeded")

    # missing_segments: revise to anchor 7 (preserved); window [5..9] needs
    # seq 5 which rotated out of the ring and was never preserved.
    before = snapshot_state(store)
    try:
        store.revise_order(order["id"], 7)
        rep.check("T3 window gap -> MissingSegments [5]", False)
    except MissingSegments as exc:
        rep.check("T3 window gap -> MissingSegments [5]",
                  exc.missing_seqs == [5] and exc.window == [5, 6, 7, 8, 9])
    assert_unchanged("missing_segments")

    # write failure: force the preserve copy inside the revision to fail.
    original_copy = store._copy_ring_to_preserve_locked

    def boom(seq: int, expected_sha: str | None = None) -> bool:
        raise StoreError(f"simulated disk full while preserving seq={seq}")

    store._copy_ring_to_preserve_locked = boom  # type: ignore[method-assign]
    before = snapshot_state(store)
    try:
        # anchor 10 -> window [8..12]; seq 11 is in the ring but not yet
        # preserved by THIS order, so the revision must copy it and then fail.
        store.revise_order(order["id"], 10)
        rep.check("T3 simulated write failure propagates", False)
    except StoreError as exc:
        rep.check("T3 simulated write failure propagates", "disk full" in str(exc))
    assert_unchanged("write failure")
    store._copy_ring_to_preserve_locked = original_copy  # type: ignore[method-assign]

    # And the same revision succeeds once writes work again.
    ok = store.revise_order(order["id"], 10)
    rep.check("T3 revision succeeds after the transient write failure",
              ok["anchor_seq"] == 10 and ok["window"] == [8, 9, 10, 11, 12]
              and ok["revision_applied"] is True)
    rep.check("T3 successful revision appends exactly one audit row",
              len(store.get_order(order["id"])["revisions"]) == 1)
    rep.check("T3 no temp files left in tmp/",
            list(config.TMP_DIR.glob(".copy-*.tmp")) == [])

    store.close()


def main() -> int:
    rep = Report()
    try:
        test_happy_path(rep)
        test_download_pin(rep)
        test_rollback_branches(rep)
    finally:
        pass  # keep RUN_DIR for inspection on failure; print its location
    total = len(rep.checks)
    failed = rep.failed
    print("\n" + "=" * 72)
    print(f"REVISION STORE TEST: {total - failed}/{total} checks passed, {failed} failed")
    print("=" * 72)
    if failed:
        print(f"[info] run directory retained at {RUN_DIR}")
        return 1
    shutil.rmtree(RUN_DIR, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
