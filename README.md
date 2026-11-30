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
   分路统计）。

## API

- `POST /api/drill` — 跑一次演练。参数：
  `size`（文件大小）、`chunk_size`、`pace_ms`（发送节奏）、
  `backup_cut`（`none|up|down`，备用路断流方向）、`probe_timeout_ms`、
  `settle_ms`、`seed`（内容可复现）。
- `GET /api/paths` — 两路转发的实时计数与断流状态。
- `GET /api/health` — 健康检查。

返回要点：`switch_result`（success/failed/skipped）、`packets`（两路实收/丢弃包数）、
`bytes_received_when_path_a_closed`（关原路时已收字节数）、`file.sha256_*`（成品
SHA-256 及比对）、`connection`（两端 ODCID 一致证明同一连接、`upload_stream_id`）、
`body_bytes_via`、`endpoint_packets_received`、`timeline`（演练时间线）。

## 验证

```bash
scripts/e2e.sh            # 依次跑：换路成功 / 上行断流 / 下行断流
```

## 结构

```
app/
  main.py        FastAPI 入口（/docs、/api/drill、/api/paths）
  core.py        演练编排：半份触发、探测、换路、关原路、结果汇总
  quic_parts.py  QUIC 客户端/服务端协议（aioquic），路径登记/提升
  relay.py       UDP 转发中继，支持单向断流与包计数
  certs.py       启动时生成自签名证书
```

说明：aioquic 暂无客户端主动换路的公开 API，实现中使用了其 RFC 9000 路径管理机制
的内部接口（`_network_paths`，代码中有标注），语义与真实 QUIC 连接迁移一致。
