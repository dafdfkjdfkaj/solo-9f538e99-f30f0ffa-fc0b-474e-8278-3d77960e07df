# 诊断包上传网关（FastAPI + h2）

站点经网关把带编号的诊断包上传到归档接收端。网关与当前接收端之间只建
**一条明文 HTTP/2（h2c）连接**，所有并发上传在该连接上多路复用。旧端
下线演练（暂扣回执 / GOAWAY / 断线）时，网关按规则把在途请求重发到新端。

## 组件

| 进程 | 端口 | 说明 |
|---|---|---|
| `gateway` | 8000 (HTTP/1.1) | FastAPI 网关：`POST /docs`、`GET /gateway/stats`、`GET /gateway/overview`、`POST /gateway/reset` |
| `receiver-old` | 9001 (h2c) / 19001 (控制) | 旧接收端：归档 + 演练控制 |
| `receiver-new` | 9002 (h2c) / 19002 (控制) | 新接收端：归档 + 演练控制 |

## 运行

```bash
# Docker Compose（推荐）
docker compose up --build

# 或本地直接跑
pip install -r requirements.txt
scripts/run_local.sh
```

跑故障转移演练（两个阶段：GOAWAY 重发 + 断线报未知，可重复执行）：

```bash
python3 scripts/demo_drill.py
```

跑暂存准入演练（队首越过、`wait_ms` 超时 429、`/gateway/stats` 查看排队）：

```bash
python3 scripts/demo_admission.py
```

跑测试（标准库 unittest，进程内起全部组件；准入调度器本身仅依赖标准库，
`test_admission.py` 在未安装 h2/FastAPI 的环境也能单独运行）：

```bash
python3 -m unittest discover -s tests -v
```

## 上传：`POST /docs`

```json
{"id": "pkg-1", "body": "...", "body_base64": false, "wait_ms": 2000}
```

- 正文按字节计（UTF-8 或 base64 解码后），**单包 > 8 KiB（8192 字节）直接 413 拒收**；
  超过暂存总额度上限的包也 413（永远放不下）。
- `wait_ms`：可选**正整数**，从入队起按毫秒计时；省略表示不限时。传 0 或负数返回 422。
- 暂存额度不足时新包进入**准入队列**等待（请求挂起），在途请求不受影响。调度规则：
  1. **队首放得下就先收队首**；
  2. 队首放不下时，收**队首之后最早到且放得下**的包——队首最多被越过 **2 次**；
  3. 队首被越过 2 次后，空余字节**留给队首**，在它准入或超时前其它包不得再越过；
  4. 包在 `wait_ms` 到期时仍未准入，返回 **429**，且**不开任何流**、不占额度；
     队首到期时即使没有额度释放，也立即按新队首重新判定。
- 响应在结果确定后返回：
  - `{"status": "archived", "endpoint": "...", "stream_id": n, "receipt": {...}}`
  - `{"status": "unknown", "note": "..."}`（断线且无回执，归档结果未知）
  - `429 {"detail": "..."}`（准入超时，未开流）

## 故障转移规则

- 网关始终只与**当前端**保持一条 h2c 连接；初始为旧端。
- 旧端 **GOAWAY(last_stream_id)**：
  - 流号 **> last_stream_id** 的在途请求：带原正文向新端**重发一次**；
  - 流号 **≤ last_stream_id** 的在途请求：留在旧连接上等回执（旧端之后
    放出暂扣回执即可正常完成）；其正文**立即释放**（已确定无需重发）。
- 旧端**断线**（无 GOAWAY）：无回执的在途请求一律报 **unknown**，不重发
  （无法区分对端是否已处理，避免双写）；后续新包故障转移到新端。
- **有额度的新包在旧流回执前即可送往新端**（只受暂存额度约束）。
- 两个端点都耗尽后，`POST /docs` 返回 503；`POST /gateway/reset` 可复位
  到第一个端点重新演练（在途请求全部判 unknown，账本与峰值清零）。

## 暂存（为重发保留正文）

- 准入时按正文**实际字节**计入暂存，上限 `STAGING_CAP_BYTES`（默认 64 KiB）。
- 准入不是严格 FIFO：队首放得下先收队首；放不下时让后面最早到且放得下的
  包先收（队首最多被越过 2 次），越过 2 次后空余字节保留给队首，直到它
  准入或 `wait_ms` 超时（429，不开流）。
- 释放时机（确定无需重发即释放）：收到回执 / GOAWAY 判定 ≤ last_stream_id /
  最后一次允许的发送完成（发往最终端或重发已完成）/ 判定 unknown。
- **GOAWAY 续送占用原有额度**：被重发的正文沿用它准入时的暂存记账，不重复
  占额；按上面的原规则释放后，这些字节才可供新包使用。
- `GET /gateway/stats` 的 `staging` 字段给出当前字节、**峰值字节**、上限、
  **正在等额度的包**（`waiting` / `waiting_packages`，含每个包的 `wait_ms`
  与已被越过次数 `overtaken`）以及累计准入超时数 `admission_timeouts`。

## 接收端演练控制（HTTP/1.1 控制口）

```
POST /control/withhold   {"enabled": true|false}  暂扣/停止暂扣回执（归档照常）
POST /control/release                             放出全部暂扣回执
POST /control/goaway     {"last_stream_id": n|null}
       每条活动连接发一次 GOAWAY；缺省 last_stream_id = 该连接最后处理的流号
POST /control/disconnect                          立即断掉全部连接（RST）
POST /control/reset                               清空归档与演练状态
GET  /stats                                       各包归档次数 + 正文 SHA-256
```

接收端归档是串行处理队列，`ARCHIVE_PROCESS_DELAY_MS` 可给每项加延迟，
让 GOAWAY 演练自然形成"已处理 / 未处理"分流（compose 中旧端为 150ms）。
GOAWAY 后流号 > last 的流即使到达也**不予归档**（由网关重发到新端），
从机制上保证每包全网只归档一次。

## 查询

- `GET /gateway/stats`：暂存当前/峰值/上限、**等额度的包与累计准入超时**、
  活动端点、各连接状态、各包账本（含 `wait_ms`、`overtaken` 等准入字段）。
- `GET /gateway/overview`：网关暂存 + 两个接收端的各包归档次数与 SHA-256 汇总。
- `GET http://<接收端控制口>/stats`：单端归档明细。

## 环境变量

网关：`ENDPOINTS=name@host:port,...`、`CONTROL_URLS=name=url,...`、
`STAGING_CAP_BYTES`（默认 65536）、`MAX_DOC_BYTES`（默认 8192）、`PORT`。

接收端：`RECEIVER_NAME`、`DATA_PORT`、`CONTROL_PORT`、
`ARCHIVE_PROCESS_DELAY_MS`。

## 实现要点

- 准入调度器（`gateway/admission.py`，仅依赖标准库）：一个专用调度任务串行
  判定队列——队首优先、最多被越过 2 次、越过后为队首保留空余字节；
  `wait_ms` 到期把包移出队列并经 per-record Future 抛 `AdmissionTimeout`
  （API 层映射为 429，不开流）；队首到期会立即重判新队首，无需额度释放。
  唤醒用“每轮一个新 Future + 滞留 kick 计数”，避免 Event set/clear 丢唤醒，
  也避免多等待者争用一把 Condition 锁导致队首饥饿。
- 网关 h2 客户端（`gateway/h2client.py`）：单连接多路复用，流控窗口等待，
  GOAWAY 后按 RFC 7540 §6.8 继续接收 ≤ last 流的回执（h2 状态机会在
  RECV_GOAWAY 后 CLOSED，这里拨回 CLIENT_OPEN 让在途旧流收尾）。
- 接收端（`receiver/server.py`）：GOAWAY 帧手工构造直接写出，不动 h2
  状态机，连接保持可用于已处理流的回执；处理队列在 GOAWAY 后丢弃
  > last 的流。
- 故障转移与暂存账本在 `gateway/core.py`，全部规则集中在
  `on_goaway` / `on_disconnect` / `_release`；GOAWAY 续送不新增暂存记账，
  沿用原额度直到原规则释放。
