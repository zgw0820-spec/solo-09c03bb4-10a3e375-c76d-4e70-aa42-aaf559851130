#!/usr/bin/env bash
# =============================================================================
# 输送带急停录像保全 —— 可操作的 curl API 样例（端到端走查）
#
# 前置：服务已启动，例如
#   docker compose up -d --build
# 或
#   ./scripts/run_local.sh
#
# 本脚本按 docker-compose.yml 的演示配置运行：
#   RING_KEEP_SEGMENTS=6   （录制区只留最近 6 段）
#   PRESERVE_QUOTA_SEGMENTS=8 （保全名额按去重片号计 8 个）
# 建议对全新数据卷执行：docker compose down -v && docker compose up -d --build
#
# 依赖：bash、curl、python3、jq（仅用于美观地抽取 JSON 字段）
# 可调环境变量：BASE_URL / CLIP_DIR / SEG_BYTES
# =============================================================================
set -uo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CLIP_DIR="${CLIP_DIR:-/tmp/conveyor-clips}"
SIZE="${SEG_BYTES:-65536}"
WORK="$(mktemp -d /tmp/vp-api-examples.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT

command -v jq >/dev/null 2>&1 || { echo "需要 jq（Debian: apt install jq），或直接照 README 中的 curl 样例手工执行"; exit 1; }

hr() { printf '\n\033[1;36m──────── %s ────────\033[0m\n' "$*"; }
show() { printf '$ %s\n' "$*"; }

hr "0. 等待服务健康：$BASE_URL/api/health"
for _ in $(seq 1 60); do
  curl -fsS "$BASE_URL/api/health" >/dev/null 2>&1 && break
  sleep 1
done
show "curl -sS $BASE_URL/api/health"
curl -sS "$BASE_URL/api/health"; echo

hr "1. 生成 21 个等长（${SIZE} 字节）确定性测试片段 -> $CLIP_DIR"
show "python3 scripts/make_clips.py --out $CLIP_DIR --count 21 --size $SIZE"
python3 "$REPO_ROOT/scripts/make_clips.py" --out "$CLIP_DIR" --count 21 --size "$SIZE"

hr "2. 查看初始名额与字节统计"
show "curl -sS $BASE_URL/api/stats | jq ."
curl -sS "$BASE_URL/api/stats" | jq .

hr "3. 按连续编号上传第 1..12 段（原始字节 PUT）"
for seq in $(seq 1 12); do
  name="clip-$(printf '%010d' "$seq").bin"
  resp="$(curl -sS -X PUT "$BASE_URL/api/segments/$seq" \
      -H 'Content-Type: application/octet-stream' \
      --data-binary "@$CLIP_DIR/$name")"
  echo "$resp" | jq -r '"  seq=\(.seq) status=ok sha256=\(.sha256[0:16])... ring_count=\(.ring.segments)"'
done

hr "4. 查询最新已录片号（值班员按此号申请保全）"
show "curl -sS $BASE_URL/api/segments/latest"
LATEST="$(curl -sS "$BASE_URL/api/segments/latest" | jq -r '.latest_seq')"
echo "latest_seq=$LATEST"

hr "5. 反例：用已被轮转的旧片号 5 申请（窗口 3..7，录制区只剩 7..12）→ 整单退回 409"
show "curl -sS -X POST $BASE_URL/api/orders -H 'Content-Type: application/json' -d '{\"anchor_seq\": 5}'"
curl -sS -o "$WORK/reject5.json" -w 'HTTP %{http_code}\n' -X POST "$BASE_URL/api/orders" \
  -H 'Content-Type: application/json' \
  -d '{"anchor_seq": 5}'
jq . "$WORK/reject5.json"

hr "6. 正式申请：以最新片号 12 为中心保全 10..14（当段+前后各两段）→ 201"
show "curl -sS -X POST $BASE_URL/api/orders -H 'Content-Type: application/json' -d '{\"anchor_seq\": 12}'"
curl -sS -o "$WORK/o1.json" -w 'HTTP %{http_code}\n' -X POST "$BASE_URL/api/orders" \
  -H 'Content-Type: application/json' \
  -d '{"anchor_seq": 12}'
O1_ID="$(jq -r '.id' "$WORK/o1.json")"
jq '{id, anchor_seq, window, status, ready, replayed, segments: [.segments[] | {seq, state, size}]}' "$WORK/o1.json"

hr "7. 同号重提 → 返回原单（HTTP 200，replayed=true，id 不变）"
show "curl -sS -X POST $BASE_URL/api/orders -H 'Content-Type: application/json' -d '{\"anchor_seq\": 12}'"
curl -sS -o "$WORK/replay.json" -w 'HTTP %{http_code}\n' -X POST "$BASE_URL/api/orders" \
  -H 'Content-Type: application/json' \
  -d '{"anchor_seq": 12}'
jq '{id, anchor_seq, replayed}' "$WORK/replay.json"

hr "8. 五段未齐前下载 → 409 order_not_ready（13、14 待录但已占名额）"
show "curl -sS -o /dev/null -w '%{http_code}' $BASE_URL/api/orders/$O1_ID/download"
curl -sS -w ' -> HTTP %{http_code}\n' -o "$WORK/early.json" "$BASE_URL/api/orders/$O1_ID/download"
jq . "$WORK/early.json"

hr "9. 继续录制 13、14；上传钩子自动把它们写入保全库，O1 五段齐备"
for seq in 13 14; do
  name="clip-$(printf '%010d' "$seq").bin"
  curl -sS -X PUT "$BASE_URL/api/segments/$seq" \
    -H 'Content-Type: application/octet-stream' \
    --data-binary "@$CLIP_DIR/$name" | jq -r '"  upload seq=\(.seq) copied_to_preserve=\(.copied_to_preserve) evicted=\(.evicted_seqs)"'
done
show "curl -sS $BASE_URL/api/orders/$O1_ID"
curl -sS "$BASE_URL/api/orders/$O1_ID" | jq '{id, status, ready, completed_at, pending_seqs}'

hr "10. 再录 15，申请重叠单 O2（anchor=15 → 13..17，与 O1 共用 13/14）"
curl -sS -X PUT "$BASE_URL/api/segments/15" -H 'Content-Type: application/octet-stream' \
  --data-binary "@$CLIP_DIR/clip-$(printf '%010d' 15).bin" | jq -r '"  upload seq=\(.seq) ring=\(.ring.oldest_seq)..\(.ring.newest_seq) count=\(.ring.segments)"'
curl -sS -o "$WORK/o2.json" -w 'create O2 -> HTTP %{http_code}\n' -X POST "$BASE_URL/api/orders" \
  -H 'Content-Type: application/json' -d '{"anchor_seq": 15}'
O2_ID="$(jq -r '.id' "$WORK/o2.json")"
jq '{id, window, status, ready, segments: [.segments[] | {seq, state}]}' "$WORK/o2.json"

hr "11. 录完 16、17，O2 完成；查看名额与保全写入字节数"
for seq in 16 17; do
  curl -sS -X PUT "$BASE_URL/api/segments/$seq" -H 'Content-Type: application/octet-stream' \
    --data-binary "@$CLIP_DIR/clip-$(printf '%010d' "$seq").bin" \
    | jq -r '"  upload seq=\(.seq) copied_to_preserve=\(.copied_to_preserve) evicted=\(.evicted_seqs)"'
done
show "curl -sS $BASE_URL/api/stats | jq '.preservation'"
curl -sS "$BASE_URL/api/stats" | jq '.preservation'

hr "12. 名额已满（8/8）后申请 O3（anchor=18 → 16..20）→ 409 quota_exceeded，整单退回"
curl -sS -X PUT "$BASE_URL/api/segments/18" -H 'Content-Type: application/octet-stream' \
  --data-binary "@$CLIP_DIR/clip-$(printf '%010d' 18).bin" | jq -r '"  upload seq=\(.seq) evicted=\(.evicted_seqs)"'
show "curl -sS -X POST $BASE_URL/api/orders -d '{\"anchor_seq\": 18}'"
curl -sS -o "$WORK/reject3.json" -w 'HTTP %{http_code}\n' -X POST "$BASE_URL/api/orders" \
  -H 'Content-Type: application/json' -d '{"anchor_seq": 18}'
jq . "$WORK/reject3.json"

hr "13. 被拒后录制照常：上传 19、20（录制区轮转至 15..20，O1 的 10..14 已离开录制区）"
for seq in 19 20; do
  curl -sS -X PUT "$BASE_URL/api/segments/$seq" -H 'Content-Type: application/octet-stream' \
    --data-binary "@$CLIP_DIR/clip-$(printf '%010d' "$seq").bin" \
    | jq -r '"  upload seq=\(.seq) ring=\(.ring.oldest_seq)..\(.ring.newest_seq) count=\(.ring.segments)"'
done

hr "14. 下载 O1 的五段 ZIP（此时 10..14 均已不在录制区）并逐字节校验"
show "curl -sS -OJ $BASE_URL/api/orders/$O1_ID/download"
curl -sS -L "$BASE_URL/api/orders/$O1_ID/download" -o "$WORK/o1.zip" -w 'download -> HTTP %{http_code}, %{size_download} bytes\n'
python3 - "$WORK/o1.zip" "$CLIP_DIR" <<'PY'
import hashlib, json, sys, zipfile
zip_path, clip_dir = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(zip_path) as zf:
    assert zf.testzip() is None
    manifest = json.loads(zf.read("MANIFEST.json"))
    for item in manifest["segments"]:
        seq = item["seq"]
        got = zf.read(item["file"])
        want = open(f"{clip_dir}/clip-{seq:010d}.bin", "rb").read()
        assert got == want, f"seq {seq} byte mismatch"
        assert hashlib.sha256(got).hexdigest() == item["sha256"]
        print(f"  OK seq={seq} {len(got)} bytes sha256={item['sha256'][:16]}... (与上传原字节一致)")
print("ZIP 内五段全部与上传片段逐字节相同")
PY

hr "15. 单段原字节接口（保全副本优先）：GET /api/segments/10/raw"
curl -sS "$BASE_URL/api/segments/10/raw" -o "$WORK/seq10.bin" -w 'HTTP %{http_code} bytes=%{size_download}\n'
cmp "$WORK/seq10.bin" "$CLIP_DIR/clip-$(printf '%010d' 10).bin" && echo "seq=10 取回字节与原文件一致"

hr "完成。服务状态："
curl -sS "$BASE_URL/api/stats" | jq '{ring: .ring, preservation: .preservation}'
echo
echo "可打开交互式文档：$BASE_URL/docs"
