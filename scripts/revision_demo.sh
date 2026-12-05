#!/usr/bin/env bash
# =============================================================================
# 输送带急停录像保全 —— 改单（换窗口）API 演示
#
# 剧本（与 docker-compose.yml 演示配置 N=6、配额=8 对应；订单在 ring 还年轻
# 时建立，保全副本先于轮转落盘，之后再推进 ring）：
#   1. 录 1..12，建 O1 anchor=12[10..14]；录 13/14 后 O1 齐备。
#   2. 录 15，建 O2 anchor=15[13..17]；录 16/17 后 O2 齐备，并集 [10..17]=8。
#   3. 建完全重叠的 O4 anchor=14[12..16]，名额仍为 8/8（满额）。
#   演示 A（满额时成功改单）：
#     O1 锚点 12 -> 17（新窗口 15..19）。并集换窗后仍恰好 8 个去重片号
#     （待录片 19 也计入名额）-> 200 成功，原单号不变；失去引用的旧副本
#     10/11 被回收；随后录入第 19 段按新窗口扇出补齐，O1 转 complete。
#   演示 B（改不成仍能下载原单）：
#     O1 再改到锚点 19（窗口 17..21）会让并集变成 10 > 8 -> 409
#     quota_exceeded，原单和名额占用全部照旧，原单 ZIP 仍可下载且字节不变。
#   附带分支：新锚点已被别单占用(anchor_in_use)、新锚点未录(anchor_not_recorded)。
#
# 前置：服务已按 docker-compose.yml 启动：
#   docker compose up -d --build
# 建议对全新数据卷执行：
#   docker compose down && rm -rf ./data && docker compose up -d --build
#
# 依赖：bash、curl、python3、jq
# 可调环境变量：BASE_URL / CLIP_DIR / SEG_BYTES
# =============================================================================
set -uo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CLIP_DIR="${CLIP_DIR:-/tmp/conveyor-clips-revise}"
SIZE="${SEG_BYTES:-65536}"
WORK="$(mktemp -d /tmp/vp-revise-demo.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
PASS=0
FAIL=0

command -v jq >/dev/null 2>&1 || { echo "需要 jq（Debian: apt install jq）"; exit 1; }

hr() { printf '\n\033[1;36m──────── %s ────────\033[0m\n' "$*"; }
ok() { echo "  ✅ $1"; PASS=$((PASS + 1)); }
bad() { echo "  ❌ $1"; FAIL=$((FAIL + 1)); }
# check <描述> <成功时为0的条件值>
check() { if [ "$2" -eq 0 ]; then ok "$1"; else bad "$1"; fi; }

hr "0. 等待服务健康并核对演示配置（N=6、配额=8、空库）"
for _ in $(seq 1 60); do
  curl -fsS "$BASE_URL/api/health" >/dev/null 2>&1 && break
  sleep 1
done
CFG="$(curl -sS "$BASE_URL/api/stats")"
echo "$CFG" | jq '{ring_keep: .config.ring_keep_segments, quota: .config.preserve_quota_segments, used: .preservation.used_segments, orders: .preservation.orders_total}'
KEEP="$(echo "$CFG" | jq -r '.config.ring_keep_segments')"
QUOTA="$(echo "$CFG" | jq -r '.config.preserve_quota_segments')"
if [ "$KEEP" != "6" ] || [ "$QUOTA" != "8" ]; then
  echo "⚠️  当前服务不是演示配置（ring=$KEEP quota=$QUOTA），片号推演会失真。"
  echo "   请用全新数据卷重启：docker compose down && rm -rf ./data && docker compose up -d --build"
  exit 1
fi
if [ "$(echo "$CFG" | jq -r '.preservation.orders_total')" != "0" ]; then
  echo "⚠️  服务里已有订单，请用全新数据卷重启后再跑本演示。"
  exit 1
fi

hr "1. 生成 22 个等长（${SIZE} 字节）确定性测试片段 -> $CLIP_DIR"
python3 "$REPO_ROOT/scripts/make_clips.py" --out "$CLIP_DIR" --count 22 --size "$SIZE" >/dev/null
echo "  已生成 clip-0000000001.bin .. clip-0000000022.bin"

upload() { # upload <seq>
  curl -sS -X PUT "$BASE_URL/api/segments/$1" \
    -H 'Content-Type: application/octet-stream' \
    --data-binary "@$CLIP_DIR/clip-$(printf '%010d' "$1").bin"
}

hr "2. 录 1..12（ring 留最近 6 段 7..12），建 O1 anchor=12 -> 窗口 10..14"
for seq in $(seq 1 12); do upload "$seq" >/dev/null; done
curl -sS -X POST "$BASE_URL/api/orders" -H 'Content-Type: application/json' \
  -d '{"anchor_seq": 12}' -o "$WORK/o1.json" -w '  O1 HTTP %{http_code}\n'
O1_ID="$(jq -r '.id' "$WORK/o1.json")"
check "O1 受理 201，窗口 [10..14]，13/14 待录" \
  "$([ "$(jq -r '.id' "$WORK/o1.json")" != null ] && [ "$(jq -rc '.window' "$WORK/o1.json")" = '[10,11,12,13,14]' ] && [ "$(jq -rc '.pending_seqs' "$WORK/o1.json")" = '[13,14]' ] && echo 0 || echo 1)"

hr "3. 录 13/14 -> 上传钩子扇出，O1 齐备；再录 15，建 O2 anchor=15 -> 13..17"
for seq in 13 14; do
  echo "  upload $seq copied=$(upload "$seq" | jq -rc '.copied_to_preserve')"
done
check "O1 五段齐备 complete" "$([ "$(curl -sS "$BASE_URL/api/orders/$O1_ID" | jq -r '.status')" = complete ] && echo 0 || echo 1)"
upload 15 >/dev/null
curl -sS -X POST "$BASE_URL/api/orders" -H 'Content-Type: application/json' \
  -d '{"anchor_seq": 15}' -o "$WORK/o2.json" -w '  O2 HTTP %{http_code}\n'
O2_ID="$(jq -r '.id' "$WORK/o2.json")"
check "O2 受理 201，窗口 [13..17]，16/17 待录" \
  "$([ "$(jq -r '.id' "$WORK/o2.json")" != null ] && [ "$(jq -rc '.window' "$WORK/o2.json")" = '[13,14,15,16,17]' ] && echo 0 || echo 1)"

hr "4. 录 16/17 -> O2 齐备，并集 [10..17]=8；再建完全重叠的 O4 anchor=14[12..16]"
for seq in 16 17; do
  echo "  upload $seq copied=$(upload "$seq" | jq -rc '.copied_to_preserve')"
done
check "名额用满 8/8" "$([ "$(curl -sS "$BASE_URL/api/stats" | jq -r '.preservation.used_segments')" = 8 ] && echo 0 || echo 1)"
curl -sS -X POST "$BASE_URL/api/orders" -H 'Content-Type: application/json' \
  -d '{"anchor_seq": 14}' -o "$WORK/o4.json" -w '  O4 HTTP %{http_code}\n'
O4_ID="$(jq -r '.id' "$WORK/o4.json")"
check "O4 受理且立即齐备（全重叠，零新增名额/字节）" \
  "$([ "$(jq -r '.ready' "$WORK/o4.json")" = true ] && [ "$(curl -sS "$BASE_URL/api/stats" | jq -r '.preservation.used_segments')" = 8 ] && echo 0 || echo 1)"

hr "5. 再录第 18 段推进 ring（此时 ring=13..18；保全库仍为 10..17）"
upload 18 >/dev/null
curl -sS "$BASE_URL/api/stats" | jq '{ring_oldest: .ring.oldest_seq, ring_newest: .ring.newest_seq, used: .preservation.used_segments, preserved: .preservation.preserved_segment_count}'

hr "6a. 反例：新锚点 15 已被 O2 用作锚点 -> 409 anchor_in_use，原单不变"
curl -sS -o "$WORK/r1.json" -w '  HTTP %{http_code}\n' -X POST \
  "$BASE_URL/api/orders/$O1_ID/revise" -H 'Content-Type: application/json' \
  -d '{"new_anchor_seq": 15}'
jq '.detail | {code, anchor_seq, holder_order_id}' "$WORK/r1.json"
check "错误码 anchor_in_use 且 holder 指向 O2" \
  "$([ "$(jq -r '.detail.code' "$WORK/r1.json")" = anchor_in_use ] && [ "$(jq -r '.detail.holder_order_id' "$WORK/r1.json")" = "$O2_ID" ] && echo 0 || echo 1)"
check "O1 锚点仍是 12（回滚无副作用）" "$([ "$(curl -sS "$BASE_URL/api/orders/$O1_ID" | jq -r '.anchor_seq')" = 12 ] && echo 0 || echo 1)"

hr "6b. 反例：新锚点 30 还没录 -> 409 anchor_not_recorded，原单不变"
curl -sS -o "$WORK/r2.json" -w '  HTTP %{http_code}\n' -X POST \
  "$BASE_URL/api/orders/$O1_ID/revise" -H 'Content-Type: application/json' \
  -d '{"new_anchor_seq": 30}'
jq '.detail | {code, anchor_seq, latest_seq}' "$WORK/r2.json"
check "错误码 anchor_not_recorded" "$([ "$(jq -r '.detail.code' "$WORK/r2.json")" = anchor_not_recorded ] && echo 0 || echo 1)"
check "O1 锚点仍是 12（回滚无副作用）" "$([ "$(curl -sS "$BASE_URL/api/orders/$O1_ID" | jq -r '.anchor_seq')" = 12 ] && echo 0 || echo 1)"

hr "7. 演示 A：满额下 O1 锚点 12 -> 17（新窗口 15..19），并集仍为 8 -> 200"
echo '  $ curl -X POST '$BASE_URL'/api/orders/'$O1_ID'/revise -d {"new_anchor_seq":17}'
curl -sS -o "$WORK/rev.json" -w '  HTTP %{http_code}\n' -X POST \
  "$BASE_URL/api/orders/$O1_ID/revise" -H 'Content-Type: application/json' \
  -d '{"new_anchor_seq": 17}'
jq '{id, anchor_seq, previous_anchor_seq, window, previous_window, status, ready, revision_applied, reclaimed_seqs, pending_seqs, revisions}' "$WORK/rev.json"
check "返回同一原单号" "$([ "$(jq -r '.id' "$WORK/rev.json")" = "$O1_ID" ] && echo 0 || echo 1)"
check "新窗口 == [15,16,17,18,19]" "$([ "$(jq -rc '.window' "$WORK/rev.json")" = '[15,16,17,18,19]' ] && echo 0 || echo 1)"
check "旧窗口回显 == [10,11,12,13,14]" "$([ "$(jq -rc '.previous_window' "$WORK/rev.json")" = '[10,11,12,13,14]' ] && echo 0 || echo 1)"
check "旧副本 10/11 已回收 reclaimed_seqs=[10,11]" "$([ "$(jq -rc '.reclaimed_seqs' "$WORK/rev.json")" = '[10,11]' ] && echo 0 || echo 1)"
check "改单后 19 待录、其余 4 片已保全（ready=false, pending=[19]）" \
  "$([ "$(jq -r '.ready' "$WORK/rev.json")" = false ] && [ "$(jq -rc '.pending_seqs' "$WORK/rev.json")" = '[19]' ] && echo 0 || echo 1)"

hr "8. 用原单号查询 -> 新窗口；名额按各单不同片号合计（待录 19 也计入）"
GOT="$(curl -sS "$BASE_URL/api/orders/$O1_ID")"
echo "$GOT" | jq '{id, anchor_seq, window, status, pending_seqs, revisions: [.revisions[] | {revision_no, previous_anchor_seq, new_anchor_seq}]}'
check "原单号查到新锚点 17" "$([ "$(echo "$GOT" | jq -r '.anchor_seq')" = 17 ] && echo 0 || echo 1)"
check "审计记录 1 条（12 -> 17）" "$([ "$(echo "$GOT" | jq -r '.revisions | length')" = 1 ] && echo 0 || echo 1)"
ST="$(curl -sS "$BASE_URL/api/stats" | jq '.preservation')"
echo "$ST" | jq '{used_segments, remaining_segments, reserved_unique_seqs, preserved_segment_count, preserved_bytes_written}'
check "名额仍 8/8，并集变为 [12..19]（含待录 19）" \
  "$([ "$(echo "$ST" | jq -r '.used_segments')" = 8 ] && [ "$(echo "$ST" | jq -rc '.reserved_unique_seqs')" = '[12,13,14,15,16,17,18,19]' ] && echo 0 || echo 1)"
check "保全文件 7 个（回收 10/11 两个、新复制 18 一个；待录 19 尚未写字节）" \
  "$([ "$(echo "$ST" | jq -r '.preserved_segment_count')" = 7 ] && [ "$(echo "$ST" | jq -r '.preserved_bytes_written')" = $((7 * SIZE)) ] && echo 0 || echo 1)"

hr "9. 录入第 19 段 -> 按新窗口扇出补齐，O1 转 complete（后续录入按新窗口补齐）"
FAN19="$(upload 19 | jq -rc '.copied_to_preserve')"
echo "  upload 19 copied_to_preserve=$FAN19"
check "19 被新窗口扇出复制" "$([ "$FAN19" = '[19]' ] && echo 0 || echo 1)"
check "O1 五段齐备 status=complete" "$([ "$(curl -sS "$BASE_URL/api/orders/$O1_ID" | jq -r '.status')" = complete ] && echo 0 || echo 1)"

hr "10. 回收核对：10/11 原片已不可取回；仍被别单引用的 12 正常可取回"
S10="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE_URL/api/segments/10/raw")"
S11="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE_URL/api/segments/11/raw")"
S12="$(curl -sS -o "$WORK/seq12.bin" -w '%{http_code}' "$BASE_URL/api/segments/12/raw")"
echo "  raw 10 -> HTTP $S10, raw 11 -> HTTP $S11, raw 12 -> HTTP $S12"
check "segments/10/raw 与 11/raw 均 404" "$([ "$S10" = 404 ] && [ "$S11" = 404 ] && echo 0 || echo 1)"
check "segments/12/raw 仍 200 且字节不变" "$([ "$S12" = 200 ] && cmp -s "$WORK/seq12.bin" "$CLIP_DIR/clip-0000000012.bin" && echo 0 || echo 1)"

hr "11. 演示 B：O1 再改到锚点 19（窗口 17..21），并集 10 > 8 -> 409，原单照旧"
echo '  $ curl -X POST '$BASE_URL'/api/orders/'$O1_ID'/revise -d {"new_anchor_seq":19}'
curl -sS -o "$WORK/r3.json" -w '  HTTP %{http_code}\n' -X POST \
  "$BASE_URL/api/orders/$O1_ID/revise" -H 'Content-Type: application/json' \
  -d '{"new_anchor_seq": 19}'
jq '.detail | {code, quota_segments, used_segments, window, would_use_segments}' "$WORK/r3.json"
check "错误码 quota_exceeded 且 would_use=10" \
  "$([ "$(jq -r '.detail.code' "$WORK/r3.json")" = quota_exceeded ] && [ "$(jq -r '.detail.would_use_segments' "$WORK/r3.json")" = 10 ] && echo 0 || echo 1)"
GOT="$(curl -sS "$BASE_URL/api/orders/$O1_ID")"
check "O1 仍是锚点 17 / 窗口 15..19（失败回滚，审计仍只有 1 条）" \
  "$([ "$(echo "$GOT" | jq -r '.anchor_seq')" = 17 ] && [ "$(echo "$GOT" | jq -rc '.window')" = '[15,16,17,18,19]' ] && [ "$(echo "$GOT" | jq -r '.revisions | length')" = 1 ] && echo 0 || echo 1)"
check "名额占用维持 8/8" "$([ "$(curl -sS "$BASE_URL/api/stats" | jq -r '.preservation.used_segments')" = 8 ] && echo 0 || echo 1)"

hr "12. 改不成之后，原单（窗口 15..19）ZIP 仍可下载且五段逐字节一致"
curl -sS -L "$BASE_URL/api/orders/$O1_ID/download" -o "$WORK/o1.zip" -w '  download HTTP %{http_code}, %{size_download} bytes\n'
python3 - "$WORK/o1.zip" "$CLIP_DIR" <<'PY'
import json, sys, zipfile
zip_path, clip_dir = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(zip_path) as zf:
    assert zf.testzip() is None
    manifest = json.loads(zf.read("MANIFEST.json").decode())
    seqs = [item["seq"] for item in manifest["segments"]]
    assert seqs == [15, 16, 17, 18, 19], seqs
    for item in manifest["segments"]:
        data = zf.read(item["file"])
        want = open(f"{clip_dir}/clip-{item['seq']:010d}.bin", "rb").read()
        assert data == want, f"seq {item['seq']} byte mismatch"
    print(f"  ZIP 内五段 {seqs} 全部与上传原片逐字节一致")
PY
check "原单 ZIP 五段字节校验通过" "$?"

hr "最终统计"
curl -sS "$BASE_URL/api/stats" | jq '{ring: .ring, preservation: .preservation}'

echo
echo "=================================================================="
echo "改单 API 演示结果：PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ] && echo "全部演示断言通过" || echo "存在失败项，请检查上面的 ❌"
echo "=================================================================="
exit "$FAIL"
