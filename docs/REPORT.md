# 完工报告：输送带急停录像保全服务

日期：2026-12-05
范围：FastAPI 服务 + 本地卷循环录制 + 急停保全（±2 段）+ 名额/字节统计 + Docker Compose + API 样例与实测。

---

## 1. 实现内容

### 1.1 技术栈

- 后端：Python 3.11（代码兼容 3.11/3.12）、FastAPI 0.165、Uvicorn 0.55、Pydantic v2、`python-multipart`；元数据用标准库 `sqlite3`（WAL 模式），不引入额外数据库服务。
- 容器：`python:3.12-slim` + 单进程 Uvicorn；`docker-compose.yml` 绑定挂载 `./data:/data`，带 healthcheck。
- 测试/样例：仅用 Python 标准库的 `scripts/smoke_test.py`（可自启服务器或对接外部服务）、`scripts/make_clips.py`（确定性等长合成片段）、`scripts/api_examples.sh`（curl + jq 全流程走查）、`scripts/run_local.sh`（无 Docker 本地启动）。

### 1.2 交付文件

| 文件 | 职责 |
| --- | --- |
| `app/config.py` | 环境变量配置：`DATA_DIR`、`RING_KEEP_SEGMENTS`(N)、`PRESERVE_QUOTA_SEGMENTS`、`WINDOW_HALF` |
| `app/storage.py` | 核心领域与存储：SQLite schema、环形轮转、保全复制、订单/幂等、名额并集核算、状态机、ZIP 导出、统计 |
| `app/schemas.py` | `POST /api/orders` 请求模型（`anchor_seq` 可空，≥1） |
| `app/main.py` | FastAPI 路由、流式上传（raw PUT 与 multipart POST）、错误码映射、ZIP/原字节下载、生命周期日志 |
| `requirements.txt` | fastapi / uvicorn[standard] / python-multipart |
| `Dockerfile` | 镜像构建、`/data` 卷、HEALTHCHECK、Uvicorn 启动命令 |
| `docker-compose.yml` | 服务定义：`127.0.0.1:8000:8000`、演示配置 N=6/配额=8、`./data` 绑定卷、healthcheck |
| `.dockerignore` / `.gitignore` | 排除 `.venv`、`data*`、`__pycache__` 等 |
| `scripts/make_clips.py` | 生成严格等长、内容确定、带片号标记的测试片段与 `manifest.json` |
| `scripts/smoke_test.py` | 129 项端到端断言；默认自启临时服务器，`--base-url` 对接已有服务 |
| `scripts/api_examples.sh` | 可直接运行的 curl 操作样例（含拒绝分支与下载字节校验） |
| `scripts/run_local.sh` | 本地虚拟环境一键启动（默认 N=6/配额=8，`DATA_DIR=./data-local`） |
| `README.md` | 需求对照、快速开始、API 样例、配置表、测试说明 |

### 1.3 数据模型与存储不变量

```
DATA_DIR/
  ring/seg-<seq:012d>.bin      # 录制区：SQLite segments 表登记当前在场片段
  preserve/seg-<seq:012d>.bin  # 保全库：preserved_segments 表，每个片号至多一份
  tmp/                         # 上传 .part、保全 .copy-*.tmp、导出 *.zip（即用即删）
  state.db                     # meta(latest_seq) / segments / preserved_segments / orders / order_segments
```

- `orders.anchor_seq` 唯一 → **同号重提返回原单**（`create_order` 先查 anchor，命中即返回 `replayed=true`）。
- `order_segments(order_id, seq, offset)` 记录每单 5 个片号及相对锚点偏移（-2..+2）；**未来片号在建单时即写入**，因此立即占用名额。
- 名额 = `SELECT COUNT(DISTINCT seq) FROM order_segments`（所有已受理单窗口的并集）。新单增量 = 窗口中不在并集内的片号数；`used + new_unique > 配额` 即整单拒绝。
- 保全字节数 = `SELECT COALESCE(SUM(size),0) FROM preserved_segments`：每个唯一片号只在首次需要时把 `ring/` 字节**复制**一份到 `preserve/`（临时文件 + `os.replace` 原子落盘，复制时重算 SHA-256 与上传校验比对）；重叠单复用同一副本，不重复写、不重复计字节。
- 订单状态：5 个片号全部出现在 `preserved_segments` 时置 `complete` 并记 `completed_at`；下载接口以此为门禁。
- 所有写操作在单进程 `threading.RLock` + 单 SQLite 连接 + `BEGIN IMMEDIATE` 事务中完成，异常回滚；文件先写临时名再原子 rename。

### 1.4 关键流程

1. **上传**：`PUT /api/segments/{seq}` 以 `request.stream()` 分块落 `tmp/*.part` 并流式 SHA-256（大片段不占内存）；`anyio.to_thread` 调 `commit_upload`：rename 进 ring → upsert `segments` → 更新 `latest_seq` → **先**把该片扇出复制给所有覆盖它的待录订单 → 按 `latest-N` 删除超限 ring 文件与记录 → 刷新相关订单完成状态 → 提交。multipart 路径等价。
2. **下单**：校验 anchor ≥ 3 → 计算窗口 → 幂等查询 → **缺旧片检查**（窗口内 `seq ≤ latest_seq` 的片号必须在 `segments`(ring) 或 `preserved_segments` 中，否则 `missing_segments` 409）→ **名额并集检查**（否则 `quota_exceeded` 409）→ 插入订单与 5 条预留 → 把当前已在场的旧片立即复制进保全库 → 刷新状态。拒绝路径在任何插入前抛错并回滚，**不留订单、不动计数**。
3. **下载**：未齐 → 409 `order_not_ready` 带 `pending_seqs`；齐备 → 用 `zipfile`（`ZIP_STORED`，视频字节不再压缩、保证原样）打包 5 个 `segments/seg-<seq>.bin` 与 `MANIFEST.json`（订单号、锚点、每片 size/sha256）到 `tmp/`，`FileResponse` 返回后由 `BackgroundTask` 删除临时 zip。
4. **取原字节**：`GET /api/segments/{seq}/raw` 优先返回 `preserve/` 副本，其次 ring 副本；Starlette `FileResponse` 支持 Range。

### 1.5 API 一览

| 方法路径 | 说明 | 关键状态码 |
| --- | --- | --- |
| `GET /api/health` | 健康检查（DB 探活 + latest） | 200 |
| `GET /api/stats` | ring 概况 + 名额占用/剩余/并集片号 + 保全片数与**额外写入字节** + 订单数 | 200 |
| `GET /api/segments/latest` | 最新已录片号与下一片号 | 200 |
| `GET /api/segments` | 当前 ring 片段清单 | 200 |
| `GET /api/segments/{seq}` | 单片元数据与所在位置（ring/preserve） | 200 |
| `GET /api/segments/{seq}/raw` | 原始字节（保全优先） | 200/404 |
| `PUT /api/segments/{seq}` | 原始字节上传 | 201/400 |
| `POST /api/segments` | multipart 上传（`seq`+`file`） | 201/400 |
| `POST /api/orders` | 申请保全 `{anchor_seq?}`；同号重提原单 | 201/200/400/409 |
| `POST /api/orders/{id}/revise` | 在原单上更正锚点、换窗口 `{new_anchor_seq}`；失败整单回滚 | 200/400/404/409 |
| `GET /api/orders` | 全部订单及每片状态 | 200 |
| `GET /api/orders/{id}` | 订单详情（窗口、5 片 state/size/sha、ready） | 200/404 |
| `GET /api/orders/{id}/download` | 五段齐备后的 ZIP | 200/409/404 |
| `GET /docs` | FastAPI 交互式文档 | — |

业务错误统一为 `{"detail": {"code": ..., ...}}`，错误码：`missing_segments`、`quota_exceeded`、`order_not_ready`、`order_not_found`、`segment_not_found`、`invalid_anchor`、`anchor_not_recorded`、`anchor_in_use`、`empty_segment`、`upload_rejected`、`no_recorded_segment`。

---

## 2. 实测结果

### 2.1 测试环境

- 沙箱：Debian 12 (bookworm)，Linux 7.0；普通用户 `node`（无 sudo）。
- 运行时：Python 3.11.2 + 项目内 `.venv`（经 get-pip 引导）安装 `fastapi 0.165.2`、`uvicorn 0.55.0`、`pydantic 2.14.4`、`python-multipart 0.0.34`、`PyYAML`。
- 工具：curl 7.88.1、jq 1.7（`/usr/bin/jq`）、bash。
- **限制：本沙箱没有 Docker 运行时**——`docker`/`dockerd`/`podman`/`nerdctl` 均不在 PATH，`/var/run/docker.sock` 不存在，也无 root 安装守护进程。因此未能在此环境实际执行 `docker compose up`；第 2.5 节给出替代验证与在有 Docker 环境的复跑命令。

### 2.2 自动化端到端冒烟（自包含模式）

命令：

```bash
.venv/bin/python scripts/smoke_test.py
```

脚本自动用临时 `DATA_DIR` 拉起 `uvicorn app.main:app`（`RING_KEEP_SEGMENTS=6`、
`PRESERVE_QUOTA_SEGMENTS=8`），生成 21 个严格 64 KiB 的确定性片段，按业务剧本操作并
逐断言校验，结束后关闭服务器。结果（末次改动后复跑）：

```
SMOKE RESULT: 129/129 checks passed, 0 failed
ALL KEY OPERATIONS VERIFIED
EXIT=0
```

覆盖的关键操作（全部 PASS）：

- 1..12 段 raw PUT 全部 201 且响应 SHA-256 与本地一致；第 7 段起每次轮转淘汰 1 段；
  到 12 时 ring 恰为 `[7..12]` 共 6 段、`ring.bytes=393216=6×65536`。
- **缺旧片整单退回**：`POST /api/orders {"anchor_seq":5}` → 409
  `missing_segments`，`missing_seqs=[3,4,5,6]`、`window=[3..7]`、`latest_seq=12`；
  退回后 `orders_total=0`、`used=0`、`preserved_bytes_written=0`（无任何副作用）。
- **正常建单 O1 anchor=12** → 201，窗口 `[10..14]`；旧片 10/11/12 立即 `preserved`
  且 sha/size 正确，未来片 13/14 为 `pending` 但已计入名额：`used=5`、
  `preserved_count=3`、`preserved_bytes=196608=3×64KiB`。
- **同号重提**：再次 `anchor_seq=12` → 200、同一订单 ID、`replayed=true`；`GET` 详情一致。
- **下载门禁**：五段未齐时下载 → 409 `order_not_ready`，`pending_seqs=[13,14]`。
- 上传 13、14 时响应 `copied_to_preserve=[13]`/`[14]`（上传钩子扇出），O1 转
  `complete`；统计变为 5 片 / 327680 字节。
- **重叠单 O2 anchor=15**（窗口 `[13..17]`，与 O1 共用 13/14）→ 201；建单时 13/14
  复用已有副本、15 当场复制、16/17 待录；并集 `[10..17]` 共 8 个去重片号，
  `used=8`，而保全文件只有 6 个、字节 393216（共享不重复写）。
- 录完 16/17 后 O2 complete，`used=8/remaining=0`、`preserved_count=8`、
  `preserved_bytes_written=524288=8×64KiB`。
- 上传 18 触发 `evicted_seqs=[12]`；**名额不足整单退回**：O3 `anchor=18` → 409
  `quota_exceeded`，明细 `used=8, new_unique=[18,19,20], would_use=11`；订单列表仍只有
  anchor 12、15 两单，配额计数不变。
- **被拒后录制照常**：继续上传 19、20 均 201；ring 变为 `[15..20]` 6 段。
- **满额下完全重叠单 O4 anchor=14**（窗口 `[12..16]` 全在并集且已保全）→ 201 且立即
  `complete`；`used` 仍为 8、保全字节仍为 524288（重叠共用、零额外写入）；重提返回同单。
- **轮转后取原字节**：此时 O1 的 10..14 已全部离开 ring（ring 为 15..20）。下载 O1 ZIP
  → 200，`zipfile.testzip()=None`，含 `MANIFEST.json` 与 5 个成员；逐成员与上传原片
  字节相等、SHA-256 与 manifest 一致。O4 ZIP 同样校验 `[12..16]` 全一致。
- `GET /api/segments/10/raw`（已轮转、有保全副本）字节 == 原片；`/20/raw`（仍在 ring）
  一致；`/9/raw`（轮转且从未保全）→ 404。
- **multipart 上传** seq=21 → 201 `ingest=multipart`，raw 取回字节一致。
- 错误分支：`anchor=1` → 400 `invalid_anchor`（min_anchor=3）；`anchor=0` → 422；
  未知订单详情/下载均 404。
- **磁盘布局核对（自包含模式）**：`ring/` 恰 6 个 `seg-*.bin`（16..21）；
  `preserve/` 恰 8 个文件（10..17）；`tmp/` 与 `.copy-*.tmp` 无残留；8 个保全文件
  全部与上传字节相同。

### 2.3 外部模式（对接已运行服务，等价于对 Compose 栈测试）

另起一个全新数据目录的服务器于 `127.0.0.1:18081`（同样 N=6/配额=8），执行：

```bash
.venv/bin/python scripts/smoke_test.py --base-url http://127.0.0.1:18081
# SMOKE RESULT: 125/125 checks passed, 0 failed   （少 4 项仅自包含模式才有的宿主机磁盘检查）
```

### 2.4 curl 可操作样例实跑

对全新数据目录启动服务（与 `docker-compose.yml` 相同的 6/8 配置），执行
`bash scripts/api_examples.sh`（脚本自动生成 21 个 64 KiB 片段），结果
`SCRIPT_EXIT=0`，日志中无 `parse error`/`No such file`/`curl:`/`Traceback`。
关键 HTTP 序列与输出：

| 步骤 | 结果 |
| --- | --- |
| 健康检查 / 初始 stats | 200；`used=0, bytes=0` |
| 上传 1..12 | 全部 201，`ring_count` 1→6 并保持 6；SHA 与生成器一致 |
| `GET /segments/latest` | `latest_seq=12` |
| `POST /orders {anchor:5}`（旧片已轮转） | **HTTP 409** `missing_segments`，`missing_seqs=[3,4,5,6]` |
| `POST /orders {anchor:12}` | **HTTP 201**，O1 窗口 `[10..14]`，10/11/12 preserved、13/14 pending |
| 同号重提 anchor=12 | **HTTP 200**，`{id: <同一ID>, anchor_seq:12, replayed:true}` |
| 未齐下载 O1 | **HTTP 409** `order_not_ready`，`pending_seqs=[13,14]` |
| 上传 13/14 | `copied_to_preserve=[13]`、`[14]`，evicted `[7]`、`[8]`；O1 complete |
| 上传 15 + O2 anchor=15 | 上传后 ring `10..15 count=6`；建单 **HTTP 201**，窗口 `[13..17]` |
| 上传 16/17 | 扇出 `[16]`/`[17]`，淘汰 `[10]`/`[11]`；stats `used=8`、`preserved_bytes_written=524288`、`orders_complete=2` |
| 上传 18 | `evicted=[12]` |
| O3 anchor=18 超配额 | **HTTP 409** `quota_exceeded`：`8/8 used, adds 3 new unique -> 11/8` |
| 上传 19/20（拒绝后照常） | ring 依次 `14..19 count=6`、`15..20 count=6` |
| 下载 O1 ZIP（10..14 已离 ring） | **HTTP 200，329722 字节**；Python 校验 5 个成员均与 `/tmp/conveyor-clips` 原片逐字节相同，manifest SHA 全部匹配，输出 `ZIP 内五段全部与上传片段逐字节相同` |
| `GET /segments/10/raw` + `cmp` | **HTTP 200, 65536 bytes**；`seq=10 取回字节与原文件一致` |
| 最终 stats | ring `segments=6, oldest=15, newest=20, bytes=393216`；preservation `quota=8, used=8, remaining=0, seqs=[10..17], count=8, bytes=524288, orders_total=2, complete=2` |

> 过程中曾有一版样例脚本把硬编码文件名的零填充多写了一位（12 位而非生成器的 10 位），
> curl 读到空体，服务端正确返回 400 `empty_segment`（顺带验证了空体拦截）；修正脚本后
> 全新重跑得到上表的干净结果。应用本身在两次 129/129 与 125/125 中未发现缺陷。

### 2.5 重启持久性（模拟 Compose 卷重启）

对 `DATA_DIR=/workspace/data-local`（已由 2.4 走查写入 2 单、保全 10..17）的运行实例
发 SIGTERM 停止，再用**同一数据目录**重启 Uvicorn：

- 重启前 `GET /api/orders`、`GET /api/stats` 存盘；重启后再次获取，
  `diff` 结果为 **`ORDERS JSON IDENTICAL AFTER RESTART`** 与
  **`STATS JSON IDENTICAL AFTER RESTART`**（订单 ID `ORD-F38EE1CA0A3E`/
  `ORD-7459B83A8F63`、状态 complete、`completed_at` 均保留）。
- 重启后重新下载 O1 ZIP，5 段（10..14）仍与上传原片逐字节一致
  （`RESTART DURABILITY + BYTE RETRIEVAL VERIFIED`）。

这验证了 SQLite 元数据与 `ring/`、`preserve/` 文件在进程重启/容器重建后随卷保留。

### 2.6 静态核对

- `.venv/bin/python -m py_compile app/*.py scripts/*.py` → `PY COMPILE OK`。
- `bash -n scripts/api_examples.sh scripts/run_local.sh` → `BASH SYNTAX OK`。
- `yaml.safe_load(docker-compose.yml)` → `YAML OK: ['video-preserve']`。
- `app.storage` 导入正常，`ArchiveStore` 仅定义一次，路由/存储无重复定义。
- `git status --short` 显示全部交付物为新增未跟踪文件（初始提交为空仓库）；
  `.venv/`、`data-local/`、`__pycache__/` 均被 `.gitignore` 忽略（`git check-ignore` 确认）。

### 2.7 在有 Docker 的环境复跑（建议验收命令）

```bash
docker compose up -d --build
curl -sS http://127.0.0.1:8000/api/health
bash scripts/api_examples.sh                                   # curl 全流程
python3 scripts/smoke_test.py --base-url http://127.0.0.1:8000 # 期望 125/125
docker compose logs --tail=100 video-preserve
docker compose down            # 保留 ./data；加 -v 清除卷
```

---

## 2A. 改单（按单号 + 正确片号换窗口）功能实现与实测

### 2A.1 需求到实现的对照

值班员在原纸质保全单上把选错的锚点片号更正为正确片号。新增接口
`POST /api/orders/{order_id}/revise`，请求体 `{"new_anchor_seq": k}`，
**订单号始终不变**，只把窗口替换为 `[k-2, k+2]`。

| 需求 | 实现（`app/storage.py::revise_order`） |
| --- | --- |
| 新增按单号和正确片号换窗口的 API | `POST /api/orders/{id}/revise`；同锚点重复请求为幂等 no-op |
| 新片号须已录 | 校验 `new_anchor_seq` 存在于 `segments`(ring) 或 `preserved_segments`，否则 409 `anchor_not_recorded`（带 `latest_seq`） |
| 没有被别单用作锚点 | 查 `orders.anchor_seq`（仍保留唯一约束），被他单占用返回 409 `anchor_in_use`，响应含占用方 `holder_order_id` |
| 换窗后按各单涉及的不同片号合计名额，待录片也计入 | 以「其余订单窗口片号 ∪ 新窗口」重算去重并集；新窗口的未来片号在建单式预留时立即写入 `order_segments` 并计入 |
| 缺已录原片、名额不够或写入失败，原单和占用照旧 | 全部校验在任何写之前完成；写阶段（含保全副本复制/旧副本删除）抛错即 `ROLLBACK`，事务保证窗口、名额、文件不变 |
| 改后用原单号查新窗口 | 订单 id 不变；`GET /api/orders/{id}` 返回新窗口，`revisions` 数组给出每次更正的旧/新锚点与窗口（新表 `order_revisions` 审计） |
| 接下来录入的片段按新窗口补齐 | 上传钩子本就按 `order_segments` 扇出；换窗即改预留关系，新片到达自动复制给新窗口并刷新完成状态 |
| 旧副本只在没有保全单引用、也没有下载在用时回收 | `_reclaim_orphaned_preserved_locked` 删除无任何 `order_segments` 引用的保全片；下载打包期间的 in-memory pin 表跳过这些文件 |
| 已开始打包的下载仍返回旧窗口原片 | `order_preserved_files` 在锁内快照并 pin 五个副本，`build_order_zip` 全程持有、`finally` 释放；并发改单的 GC 跳过被 pin 文件 |
| 之后发起的下载按新窗口判断齐片 | pin 随请求结束释放；新下载重新读新窗口，待录时 409 `order_not_ready`，齐备后返回新窗口 ZIP |

### 2A.2 关键设计点

1. **单事务 + 进程锁**：`revise_order` 在 `RLock` 与 `BEGIN IMMEDIATE` 内完成「校验 → 删旧
   `order_segments` → 写新预留 → 改 `orders.anchor_seq`/状态 → 复制新片 → 回收孤儿副本 →
   写审计行」。任一步抛错整体回滚，对外表现为整单无变化。
2. **名额重算口径**：不是「旧并集 ± 增量」，而是直接用换窗后的全量并集
   `{其他订单的片} ∪ {新窗口}` 与配额比较，天然正确处理重叠扩大/缩小与待录片。
3. **下载占用（pin）**：`ArchiveStore._download_pins` 为按路径引用计数的内存表。
   `build_order_zip` 先在锁内取齐五片并 pin，再在锁外打包，最后 `finally` unpin；改单 GC
   遇到被 pin 路径只跳过（保留文件与 DB 行），下载结束后由下一次改单回收。该机制与现有
   单进程 + 线程池模型一致，不引入额外依赖。
4. **审计与可追溯**：新表 `order_revisions`（自增 revision_no、前后锚点、前后窗口 JSON、
   时间戳），订单详情内嵌 `revisions`；同锚点 no-op 不写审计行。
5. **旧库兼容**：新表用 `CREATE TABLE IF NOT EXISTS` 建表，旧版本 `state.db` 启动即自动
   迁移，已用删表后的旧库实测确认（见 2A.4）。

### 2A.3 新增/改动文件

- `app/storage.py`：新增异常 `AnchorNotRecorded`、`AnchorInUse`；`order_revisions` 表与
  迁移；`revise_order`、`_reclaim_orphaned_preserved_locked`、下载 pin 三个内部方法；
  `order_preserved_files`/`build_order_zip` 接入 pin；订单详情附 `revisions`。
- `app/schemas.py`：`OrderReviseRequest { new_anchor_seq: int (>=1) }`。
- `app/main.py`：`POST /api/orders/{order_id}/revise` 路由与 400/404/409 错误码映射。
- `scripts/revision_store_test.py`（新，50 项断言）、`scripts/revision_http_gate_test.py`
  （新，HTTP 门禁）、`scripts/revision_demo.sh`（新，curl 演示）；`scripts/smoke_test.py`
  扩展改单场景（129 → 171 项）。
- `README.md`、本报告同步更新。

### 2A.4 实测结果（本环境，Python 3.11.2 + .venv，FastAPI 0.165.2）

1. **进程内领域专项** `revision_store_test.py`：**50/50 通过**。覆盖
   - 满额下成功改单：单号不变、审计行正确、并集名额（含待录片）正确、孤儿副本
     9/10 被物理删除、改单后上传 15/16 按**新窗口**扇出并使订单 complete、新窗口 ZIP
     五片与上传逐字节一致；
   - 下载 pin：打包中改单，被 pin 的旧副本 seq10 不回收且字节仍可读；释放后下一次改单
     回收 10/11；改单后新下载在新窗口未齐时抛 `OrderNotReady [16]`；
   - 全部分支整单回滚：`anchor_not_recorded`、`invalid_anchor`、未知单、`anchor_in_use`、
     `quota_exceeded`（并集 9>8）、`missing_segments`（窗口缺口 [5]）、**模拟磁盘写失败**
     ——每次失败后用快照断言订单窗口、`order_segments`、名额统计、保全文件、审计表完全
     不变；写故障恢复后同一改单成功且只产生 1 条审计行、无 `.copy-*.tmp` 残留。
2. **HTTP 端到端冒烟** `smoke_test.py`：**171/171 通过**（原 129 项全保留 + 新增 42 项）。
   新增覆盖：满额 8/8 下 O1 锚点 12→17 成功（并集恒为 8、回收 10/11、新复制 18/19）、
   `anchor_in_use`/`anchor_not_recorded`/超配额（would_use=11）/旧片缺失各 409 且零副作用、
   失败后原单 ZIP 仍 200 且字节正确、磁盘上 10/11 文件确实消失而 12..19 字节不变。
3. **HTTP 下载门禁** `revision_http_gate_test.py`：**14/14 通过**。改单后新窗口有待录片时
   下载 409 `order_not_ready [19]`；录入 19 扇出后下载 200，ZIP 为新窗口 [15..19] 且
   逐字节一致；被回收片 `available_bytes=false`。
4. **curl 可操作演示** `revision_demo.sh`（对接与 Compose 同配置 N=6/配额=8 的本地服务，
   全新数据目录）：**26/26 断言通过，退出码 0**。关键证据：满额改单返回同一原单号、
   `reclaimed_seqs=[10,11]`、待录 19 占名额（used 恒 8/8）、补录 19 后 complete、超配额改单
   409 且原单 ZIP（329722 字节，五片 [15..19]）逐字节校验通过。
5. **旧库迁移**：把现有 `state.db` 删除 `order_revisions` 表后用新代码打开，表自动重建、
   既有订单/统计可读，输出 `MIGRATION OK`。
6. **回归**：原 `api_examples.sh` 全流程走查对全新服务实跑，退出码 0、无 error/traceback；
   `py_compile`、`bash -n`、`yaml.safe_load(docker-compose.yml)` 全部通过。

> 演示脚本开发过程中两次因人工推演 ring 轮转边界（N=6 时 anchor−2 是否已离场）导致剧本
> 建单被服务正确拒绝（409 missing/anchor_not_recorded）——这恰好反向验证了服务端校验；
> 调整为「ring 年轻时早建单、保全副本先落盘、再推进 ring」的时序后全绿。应用代码未因这
> 两次剧本问题产生缺陷。

---

## 3. 未完成项与限制（如实说明）

1. **Docker Compose 未在本沙箱实际启动**：环境无 Docker CLI/守护进程/socket 且非 root，
   无法执行 `docker compose up --build`。已完成的等价验证：镜像内启动命令
   `uvicorn app.main:app --host 0.0.0.0 --port 8000` 与本地实测命令仅 host 不同；
   依赖在同版本 Python 上安装并跑通全部功能；Compose YAML 与 Dockerfile 通过语法/结构
   核对。建议在具备 Docker 的环境按 2.7 复跑验收（外部模式冒烟默认 6/8 与 compose 一致）。
2. **无鉴权/加密/多租户**：API 裸奔，Compose 默认仅绑定 `127.0.0.1`；生产部署需在前面
   加反向代理、认证（如值班系统 SSO/Token）与 HTTPS，并按需把端口改为内网地址。
3. **单通道模型**：按需求只处理一路、全局连续片号；没有 `channel_id` 概念，多输送带/
   多通道需要扩展 schema 与配额维度。
4. **不强制片段等长**：服务把片段体当不透明字节存储，等长是采集端契约；测试用等长合成
   片段验证了按片计数的字节核算。若需要服务端门禁，可加 `EXPECTED_SEGMENT_BYTES`
   （长度不符返回 400 `segment_length_mismatch`），目前未实现。
5. **保全单暂无删除/过期/取消接口**：已有**改单（换窗口）**能力并会随之回收无引用副本，
   但受理单本身仍永久保留、没有删除接口；长期运行仍需配额规划或增加管理员删除订单并按
   并集重算名额的能力（当前配额模型支持重算，缺删除管理接口）。
6. **下载物为原始片段 ZIP**：未做视频拼接/转码（如合并 MP4、生成 HLS/预览）；ZIP 内附
   `MANIFEST.json` 与 SHA-256 供核验。
7. **上传为单段整流式临时文件 + 原子 rename**：未实现分片上传/断点续传；极大片段受
   反向代理 body 限制与磁盘空间约束，适合“等长短片段、逐段 PUT”的现场采集模式。
8. **单实例存储**：SQLite + 本地卷 + 进程内锁面向单机 Compose 部署；水平扩展需换
   Postgres/对象存储与分布式锁。
9. **测试素材为合成字节**：未用真实编码视频验证播放器兼容性；由于全程字节透传并校验
   哈希，原片的编码格式不受服务影响。
10. 未创建 git 提交（用户未要求）；所有改动目前在工作区，可按需要 `git add` 后提交。

---

## 4. 结论

原始需求中的每条业务规则均已实现并通过自动化/手工实测：连续编号片段接收与 N 段循环轮转、
按最新片号 ±2 保全、同号幂等返回原单、去重片数配额与重叠共用、待录占名额、缺旧片/名额
不足整单退回且不影响录制与既有单、轮转后保全副本字节可取回（SHA-256 逐字节验证）、
五段齐备才开放 ZIP 下载、名额与保全写入字节查询、Docker Compose 与可操作样例齐备。

本次新增的**改单换窗口**能力同样逐条落地并实测：新锚点须已录且未被别单占用、按各单去重
片号重算名额（待录片计入）、缺片/超配额/写入失败整单回滚不留痕、原单号查新窗口、后续
录入按新窗口补齐、无引用且无下载在用的旧副本才回收、在途下载仍取旧窗口原片而新下载按
新窗口判齐。核心验证结果：HTTP 冒烟 **171/171**、改单进程内专项 **50/50**、下载门禁
**14/14**、改单 curl 演示 **26/26**、原 curl 走查零错误回归通过、旧库自动迁移验证通过。
唯一未在本环境完成的是真实 Docker 构建/启动（环境缺容器运行时），已在第 3.1 节说明并
给出在有 Docker 环境的复跑命令（配置与本地实测完全一致）。
