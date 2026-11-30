# 采集器上传换路演练（FastAPI + aioquic）

采集器上传诊断文件时，值班员需要确认**备用出口能否接手**。本服务用 FastAPI + aioquic
搭了一个可反复执行的演练：客户端经**两路本地 UDP 转发**（原路 A / 备用路 B）向
QUIC 服务端实传一个样例文件，在**同一 QUIC 连接、同一上传流**上演练"收到半份 →
探测备用路 → 换路 → 收完前关原路"的完整过程；备用路可模拟**任一方向断流**，不通则
报告失败、原路传到结束。

## 快速开始

```bash
docker compose up --build
# 打开 http://127.0.0.1:8000/docs ，对 POST /api/drill 点 "Try it out" 发起演练
```

本地裸跑（Python 3.11+）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 上传判定（本轮修复的核心）

**总时限** `overall_timeout_s` 管的是"上传"：从演练开始计时，客户端必须在时限内
**从原上传流（`upload_stream_id`）收齐完整回执**，并核对

- 回执 `drill_id` 与本轮一致；
- 回执字节数等于发出的文件大小；
- 回执 SHA-256 与客户端发出的内容一致（服务端也声明 `sha256_match=true`）。

三项都通过、且回执在时限内收齐，客户端才在一条新的短流上发送
`{"type":"receipt_ack","confirmed":true,...}`。服务端**只在收到这份确认后**才把本轮
成品原子写入数据卷（`tmp` 文件 + `os.replace`）。因此：

- 到期仍未确认 → `upload_result=timeout`，**不发布**本轮成品；迟到的回执即使校验
  一致也不会触发发布，数据卷里**原有文件保持不变**；
- 回执及时且校验通过 → `upload_result=success`，随后发送节奏（`pace_ms`）、换路
  稳定等待（`settle_ms`）或收尾动作都**不会**把它改判成超时（上传结果一旦判定即冻结）；
- 服务端也复核一遍（字节数、自身 SHA-256、回执发出时刻），任何一项不满足都不发布。

响应把两个结果分开给出：

- `upload_result`：`success | timeout | error` —— 上传是否在总时限内被回执确认并发布；
- `switch_result`：`success | failed | skipped | aborted` —— 备用路接手的结果。
  （`failed` 也包括"备用路已探测通、但文件已先在原路传完、无剩余内容可换"的情况，
  理由写在 `switch_reason`；`aborted` 表示演练结束时换路尚未得出结论。）

细项在 `upload`（回执到达时刻、是否在时限内、是否校验通过、确认是否送达、是否发布、
发布路径等）与 `switch`（是否迁移、关原路时已收字节、两路正文字节）中。

## /docs 演示两种回执情况

Swagger UI（`/docs`）里有两个一键演示端点：

| 端点 | 场景 | 预期 |
| --- | --- | --- |
| `POST /api/demo/timely-receipt` | 小文件，回执按时送达 | `upload_result=success`、`upload.published=true`，卷中新增成品 |
| `POST /api/demo/late-receipt` | 收齐后延迟 4s 才发回执，总时限 3s | `upload_result=timeout`、`upload.published=false`，迟到回执校验一致但不发布，卷中文件数不变 |

`POST /api/drill` 的请求体示例里也内置了这两种情况的参数；手工复现迟到回执可设
`receipt_delay_ms` 大于 `overall_timeout_s`。

## 演练过程（与实现对应）

1. 客户端经**转发路 A** 与 QUIC 服务端握手，在一条双向流（上传流）上发送
   `JSON 头 + 文件正文`，末尾 FIN；
2. 服务端实收**半个文件**时触发换路：客户端把备用路 B 登记为连接的第二条
   network path，aioquic 自动向 B 发 `PATH_CHALLENGE` 探测——**探测期间正文
   继续走路 A**（`backup_cut=up|down` 时 B 路对应方向被中继丢弃）；
3. B 路验证通过（`PATH_RESPONSE` 回来）后，客户端把 B 提升为当前路径：后续正文
   经 B 送达、回执（ACK 及最终回执）经 B 带回；确认"B 路已送正文且已带回回执"后、
   **在文件收完前**切断路 A，剩余部分全部走 B；
4. B 路不通（探测超时）→ 报告失败，文件由路 A 传到结束；
5. 服务端收齐后在**同一上传流**上回送 JSON 回执（字节数、SHA-256、服务端视角的
   分路统计）；
6. 客户端收齐并校验回执后（且仍在总时限内），在一条新的短流上回送确认；服务端
   据此发布本轮成品。

## API

- `POST /api/drill` — 跑一次演练。参数：
  `size`（文件大小）、`chunk_size`、`pace_ms`（发送节奏）、
  `backup_cut`（`none|up|down`，备用路断流方向）、`probe_timeout_ms`、
  `settle_ms`、`seed`（内容可复现）、`overall_timeout_s`（**上传总时限**）、
  `confirm_grace_ms`（回执确认往返的额外宽限，只为让服务端收到确认）、
  `receipt_delay_ms`（演示用：服务端延迟发回执，用于复现迟到回执）。
- `POST /api/demo/timely-receipt` — 一键演示回执按时到达。
- `POST /api/demo/late-receipt` — 一键演示回执迟到。
- `GET /api/paths` — 两路转发的实时计数与断流状态。
- `GET /api/products` — 数据卷中已发布的成品列表（只读）。
- `GET /api/health` — 健康检查。

返回要点：`upload_result` / `switch_result`（两个独立结果）、`upload`（回执与发布
证据）、`switch`（换路证据）、`packets`（两路实收/丢弃包数）、
`bytes_received_when_path_a_closed`、`file.sha256_*`（成品 SHA-256 及比对，未发布
时 `saved_to=null`）、`connection`（两端 ODCID 一致证明同一连接、`upload_stream_id`）、
`body_bytes_via`、`endpoint_packets_received`、`timeline`（演练时间线）。

## 验证

```bash
scripts/e2e.sh            # 换路成功 / 上行断流 / 下行断流 / 回执迟到
```

`e2e.sh` 最后一项会对比迟到回执前后的 `/api/products`，断言数据卷文件集合不变。

## 结构

```
app/
  main.py        FastAPI 入口（/docs、/api/drill、演示端点、/api/products）
  core.py        演练编排：半份触发、探测、换路、回执校验、确认与发布、结果汇总
  quic_parts.py  QUIC 客户端/服务端协议（aioquic），路径登记/提升、回执与确认
  relay.py       UDP 转发中继，支持单向断流与包计数
  certs.py       启动时生成自签名证书
```

说明：aioquic 暂无客户端主动换路的公开 API，实现中使用了其 RFC 9000 路径管理机制
的内部接口（`_network_paths`，代码中有标注），语义与真实 QUIC 连接迁移一致。
