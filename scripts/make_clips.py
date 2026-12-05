#!/usr/bin/env python3
"""Generate deterministic, equal-length dummy video segments.

The service treats segment bodies as opaque bytes, so these synthetic clips
let you exercise ingestion, rotation, preservation and byte-identical
downloads without real video. Every clip has exactly ``--size`` bytes and a
leading marker carrying its sequence number.

Examples
--------
    python3 scripts/make_clips.py --out /tmp/clips --count 20 --size 65536
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path


def make_clip(seq: int, size: int) -> bytes:
    """Return exactly ``size`` deterministic bytes for segment ``seq``."""
    marker = f"CLIP|seq={seq:010d}|bytes={size}|\n".encode("ascii")
    if len(marker) > size:
        raise ValueError(f"size {size} is too small for the {len(marker)}-byte marker")
    body_len = size - len(marker)
    out = bytearray()
    state = (seq * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF or 1
    while len(out) < body_len:
        # Deterministic LCG so regenerated clips are byte-stable.
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        out.extend(state.to_bytes(4, "little"))
    return marker + bytes(out[:body_len])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, help="directory to write clips into")
    parser.add_argument("--count", type=int, default=20, help="number of clips")
    parser.add_argument("--start", type=int, default=1, help="first sequence number")
    parser.add_argument("--size", type=int, default=65536, help="exact clip size in bytes")
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for i in range(args.count):
        seq = args.start + i
        data = make_clip(seq, args.size)
        name = f"clip-{seq:010d}.bin"
        (out_dir / name).write_bytes(data)
        manifest.append(
            {
                "seq": seq,
                "file": name,
                "size": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    print(f"wrote {args.count} equal-length clips ({args.size} bytes each) -> {out_dir}")


if __name__ == "__main__":
    main()
