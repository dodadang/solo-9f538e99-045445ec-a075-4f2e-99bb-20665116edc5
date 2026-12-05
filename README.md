# NFSv3 写回演练（单文件导出）+ 盘内块复制

用 FastAPI 模拟"虚拟机写 NFS 共享盘，服务端重启丢未落盘写入"的场景，
并在同一份导出上提供**就地复用模板块**的复制 API：
服务端以**一个本地文件**作为磁盘，客户端把 `/docs` 的内容按定长块写入，
按块号区间刷盘（COMMIT），中途模拟服务端重启，最后读回盘上内容校验。

## 实现

### 服务端模型（`app/main.py`）

| 概念 | 实现 |
| --- | --- |
| 磁盘 | 单个本地文件（`DATA_FILE`，默认 `data/export.bin`，容器内 `/data/export.bin`） |
| 块 | 定长 `BLOCK_SIZE` 字节（默认 128），块号即偏移 `block_no * BLOCK_SIZE` |
| `WRITE(UNSTABLE)` | 只进内存脏块缓存 `dirty`，返回当前写验证值（writeverf3，8 字节随机 hex） |
| `COMMIT(from,to)` | 把区间 `[from_block, to_block)` 内脏块写入文件并 `fsync`（计 1 次同步落盘），从缓存移除；刷盘失败时把块放回 `dirty` |
| 重启 | `POST /admin/restart`：清空 `dirty`（未落盘写入丢失）、重新生成写验证值、`boot+1` |
| 读回 | `GET /nfs/read?from_block&to_block`：只读盘上文件，未写过的尾部补零 |
| 指标 | `GET /stats`：请求数（write/commit/read 分项）、`syncs`（同步落盘次数）、复制计数、在途复制 `copy_in_flight`、脏块表 |

`DATA_SYNC`/`FILE_SYNC` 写也支持（直写盘并 fsync），演练只用 `UNSTABLE`。

### 盘内复制 API（`POST /copy`）

请求 `{"src_from_block": a, "src_to_block": b, "dst_start_block": c}`，
把源区间 `[a,b)` 复制到目标区间 `[c, c+(b-a))`，**两段可以重叠**。

- **受理即定源**：受理时从盘上读一份源区间快照（源区仍在 `dirty` 里的暂写块
  **不复制**，继续留给 COMMIT 处理）。因此同向/反向重叠复制都按"复制前"的
  源内容生成目标；快照在写目标任何一块之前完成，断点式复制也不会互相污染。
- **单笔并发**：同时只允许一笔复制；第二笔返回 `409 copy_busy`，带在途
  `copy_id/src/dst`。
- **目标有待刷块则拒绝**：目标区间内只要有 `dirty` 块，返回 `409
dst_has_uncommitted_blocks` 并在 `dirty_blocks` 里列出具体块号，盘面不动。
- **成功即整段落盘**：所有目标块先写到打开的文件里，最后一次 `fsync` 后才报
  `succeeded`（`syncs` +1）。受理响应给了 `copy_id`，`GET /copy/{copy_id}`
  或带 `wait_ms` 等终态。
- **读回一致**：复制过程中，触及源/目标任一区间的读会被挂起到复制结束再读盘；
  等待超过 `COPY_WAIT_SECONDS` 返回 `409 copy_in_progress` + `Retry-After`。
  所以读回只可能是完整的复制前或复制后内容，不会看到半截目标。
- **失败可回读原目标**：复制中途写盘失败时，用受理时保存的目标原内容整段写回并
  `fsync`，状态记为 `failed`、`dst_restored=true`；进程不退出、接口继续服务。
  测试可在受监管的私有实例上设 `FAIL_AT_DST_BLOCK=n` 注入故障。
- **复制期间其他 I/O 照常**：与两段无关的 WRITE/COMMIT（含 fsync）/READ 不阻塞
  （不共用全局锁，文件 I/O 用独立 fd 且只按区间登记在途操作）；复制开始前已受理
  的重叠 I/O 会先排空。涉及两段的写/刷盘/读按上述规则等待或提示重试；两段内容
  由复制负责，其他写者在这段时间内不能改这两段。
- `delay_ms_per_block` 只是测试钩子，用来把一笔复制拖长以便观察并发行为。
- 复制本身不记 write verifier；复制完成后目标块视为已落盘，客户端无需再补写。

### 客户端演练流程（`POST /exercise/run`，经 ASGI 传输调用自身 HTTP 接口）

1. `GET /docs` 取 Swagger UI 页面字节，尾部补零到块长整数倍，逐块 `WRITE UNSTABLE`；
   客户端为每块记录 `{data, verifier}`（该块最后一次 WRITE 返回的验证值），未确认不释放。
2. `POST /admin/restart`：服务端丢弃全部未落盘块，写验证值变更。
3. **分两段刷盘**（区间 `[0, n/2)` 与 `[n/2, n)`），每段：
   - 先发 `COMMIT`：比较返回验证值与客户端已知验证值；
   - 区间内**待确认块**若其写入验证值已过期（≠ 当前服务端验证值），用最新内容补写（再次 `WRITE UNSTABLE`）；
   - 再发 `COMMIT`，**只释放本次确认落盘的块**（`persisted` 与待确认集合的交集），区间外的块继续挂起。
   - 第一段靠"COMMIT 验证值变了"发现重启；第二段 COMMIT 验证值已不再变化，
     但挂起块仍带着重启前的写入验证值，**仍能识别此前那次重启**并补写。
4. `GET /nfs/read` 读回全盘，与源内容逐字节比对。

回包列出：补写块号（`rewritten_blocks`，含分段明细）、服务端请求数
（`server_requests` 及 write/commit/read 分项）、同步落盘次数（`syncs`）、
重启前后验证值、释放块号、盘上内容是否匹配等。

## 运行（Docker Compose）

```bash
docker compose up -d --build
curl -X POST http://127.0.0.1:8000/exercise/run | python3 -m json.tool
./scripts/selftest.sh            # 写回演练自测
./scripts/copy_selftest.sh       # 复制语义 + 中途写盘失败自测
docker compose down              # 数据在命名卷 nfsdata 中，down 后仍在
```

`/docs`（Swagger UI）在浏览器里可直接演示每个接口；复制示例：

```bash
# 准备：0..3 块写入并 COMMIT，然后 src=[0,4) -> dst=2（重叠复制）
curl -s -X POST localhost:8000/copy -H 'content-type: application/json' \
  -d '{"src_from_block":0,"src_to_block":4,"dst_start_block":2,"wait_ms":2000}'
curl -s 'localhost:8000/nfs/read?from_block=0&to_block=8'
```

说明：`docker compose restart nfsdrill` 即一次真实重启——进程内存中的脏块丢失、
写验证值在进程启动时重新生成，与 `/admin/restart` 语义一致；卷上的导出文件保留。
复制是内存中登记的，进程重启/`/admin/restart` 会中断复制（有在途复制时
`restart`/`reset` 返回 409）。

本地无 Docker 时等价跑法：

```bash
python3 -m venv .venv && .venv/bin/pip install -r app/requirements.txt
DATA_FILE=data/export.bin BLOCK_SIZE=128 .venv/bin/python -m uvicorn main:app --app-dir app --port 8000 &
./scripts/selftest.sh
./scripts/copy_selftest.sh
```

## 实测

本环境（Linux、Python 3.11.2，fastapi 0.165.1 / uvicorn 0.55.0 / httpx 0.29.0；
**无 Docker**，Compose 文件未执行）用 uvicorn 直跑的真实输出：

`POST /exercise/run`（`/docs` 页面字节补零成块，区间 `[0, n/2)`、`[n/2, n)`）：
`SELFTEST OK: restart survived, two-segment flush rewrote and persisted all blocks`
（重启丢弃全部 UNSTABLE 块、两段都被识别为过期并补写、读回与源逐字节一致）。

`./scripts/copy_selftest.sh` 实测输出：

```
OK overlapping copy src=[0,4) dst=2 keeps pre-copy pages
OK backward overlapping copy src=[2,6) dst=0
OK destination with dirty block rejected, blocks [4]
OK second concurrent copy rejected with copy_busy
OK unrelated flush/read during copy; ranged read waited for copy
OK dirty source block stayed with COMMIT and was not copied
OK reads during copy saw only complete images: [(9, 10, 11, 12)]
COPY SEMANTICS OK
OK mid-copy failure: dst [5, 6, 7, 8] -> [5, 6, 7, 8] | restored, service serving, later copy succeeded
COPY SELFTEST OK
```

逐项核对：

- **重叠复制（前向）**：盘面 `[1,2,3,4,5,6,7,8]`，`src=[0,4) dst=2` 后为
  `[1,2,1,2,3,4,7,8]`——目标取自复制前快照，没有被自己刚写的目标块污染。
- **重叠复制（反向）**：`src=[2,6) dst=0` 后 `[3,4,5,6,5,6,7,8]`，同样正确。
- **目标待刷块拒绝**：目标块 4 有 UNSTABLE 暂写，复制返回
  `409 {"error":"dst_has_uncommitted_blocks","dirty_blocks":[4]}`，盘面不变。
- **单笔并发**：慢复制进行中再发一笔 → `409 copy_busy`。
- **复制期间无关区间刷盘**：复制进行中，无关块 20 的 WRITE+COMMIT 在 0.5s 内
  完成（实测 ~4ms），`persisted=[20]`，无关读也立即返回；触及目标区间的读挂起
  到复制完成后返回复制后内容。
- **读一致**：把源块 0–3 改成 9–12 并刷盘，目标 `[4,8)` 复制前是 `[5,6,7,8]`、
  复制后是 `[9,10,11,12]`。复制期间另一线程循环读该段（复制放慢到 60ms/块），
  读请求被挡到复制完成后才返回，观测到的只有复制后的 `(9,10,11,12)`；复制开始前
  已受理的重叠读也会先排空。无论怎么交错，读回只会是完整的复制前或复制后内容，
  不会出现 `[9,10,7,8]` 这类混合值。
- **源区暂写留给 COMMIT**：块 0 有 UNSTABLE `0x99`，复制 `src=[0,2)` 时
  `source_dirty_blocks_left_to_commit=[0]`，目标块拿到的仍是盘上的旧值；
  随后 `COMMIT [0,1)` 把 `0x99` 落盘。
- **中途写盘失败**：受监管私有实例 `FAIL_AT_DST_BLOCK=2`，复制 4 块写到第 2 块
  抛出 `OSError`；目标读回仍为复制前的 `[5,6,7,8]`，报告 `status=failed,
  dst_restored=true`，`/stats` 的 `copy_failures/copy_rollbacks` 各 +1，
  服务继续响应且下一笔复制仍被受理。
- 上述每轮均先 `/admin/reset` 清盘再断言，重复执行结果稳定。

## 待补项

- **本环境无 Docker**：`docker compose up --build`、卷挂载、构建镜像以及 `/docs`
  在浏览器里的交互式演示都未在真实 Compose 下执行，需在有 Docker 的机器上复验。
- 失败注入靠进程环境变量 `FAIL_AT_DST_BLOCK` 在**受监管的私有实例**上触发，
  不是运行时 API；演示路径不会走到该分支。若要让"复制中途失败"成为可编排的
  演示，可考虑加一个仅测试环境开放的故障接口。
- **崩溃一致性未覆盖**：用例是"进程仍在、写失败后回滚"，不是掉电或进程被杀。
  复制写目标过程中若进程被杀/机器掉电，目标可能留在部分写入状态；回滚只保证
  进程存活场景。真正的原子性需要文件系统层面的写时复制/日志。
- **跨进程并发未覆盖**：互斥与区间登记都在单进程内存里；多 worker 或多主机
  同时访问同一导出（NFS 真实语义）会绕过限制，需要锁服务或服务端串行化。
- 超时策略是固定 `COPY_WAIT_SECONDS`（默认 2.5s）+ `Retry-After: 1`，大区间的
  复制会让触及该区间的请求直接拿到 409 而不是排队；未做进度/取消/排队。
- 慢复制是通过 `delay_ms_per_block` 测试钩子人为拖长的；真实导出上没有复制速率
  控制，大区间复制期间相关请求只能重试。
- 真实 NFS 协议面（offset/count、文件句柄、GETATTR/FSINFO）仍未实现；
  验证值仅按重启轮换，复制不参与验证值协商。
- 客户端重试无超时/退避，网络分区、补写中途再次重启未演练；段数固定为 2；
  `/docs` 内容随 FastAPI 版本变化，块数不固定。
- 指标为进程内计数，真实重启后清零，未持久化或导出 Prometheus。

