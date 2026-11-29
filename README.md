# HTTP/2 单连接多路复用流控联调

内网制品站场景的可运行演示：**一条 HTTP/2（明文 h2c）连接并发传输多份文件**，
收发两端均基于 Python [`h2`](https://python-hyper.org/projects/h2/) 库手写，
联调页用 Flask 实现，支持 `docker compose` 一键启动。

## 演示的核心行为

1. 内置两份均 **大于 64 KiB** 的文件（`file-a` 120,000 字节、`file-b` 200,000 字节，
   构建时由 `sender/generate_files.py` 确定性生成并附 SHA-256 清单）。
2. 接收端在**同一条 TCP/h2 连接**上开两路流下载：
   - 流 1（file-a）：自动消费，DATA 到达即写盘并回 `WINDOW_UPDATE`；
   - 流 3（file-b）：**从暂停状态开始**，DATA 只进内存缓冲，不写盘、不回窗口。
3. 接收端**每路最多暂存 64 KiB 未消费正文**——通过把流的初始接收窗口
   （`SETTINGS_INITIAL_WINDOW_SIZE`）设为 65536，由 h2 流控硬性保证，
   暂停流收满 64 KiB 后流窗口耗尽为 0，发送端在该流上阻塞。
4. 停读一路期间，**运维仍可在同一条连接上把另一份文件完整下载**
   （连接级窗口独立于流窗口，多路互不阻塞）。
5. 发送端按 **连接级窗口与流级窗口的最小值**限量读文件；读到的正文先进入
   **连接级发送队列**攒批，**一次套接字写入可携带多帧制品 DATA**，
   且每条连接**已读未发的制品正文合计不超过 64 KiB**；
   窗口只够发一部分时先发出可发送的部分，让对端继续归还窗口。
6. 「继续」沿**原流**消费缓冲、收齐剩余 DATA，做整文件 SHA-256 校验；
   「取消」对该流发 `RST_STREAM`，发送端**丢弃该流尚未交给套接字的正文**、
   释放缓冲与文件句柄，**连接保持可用**，可立即在同一连接上开新流下载。
7. 页面实时显示每路流的**已消费字节、待消费（缓冲）字节、接收窗口余量和
   SHA-256 校验结果**，以及当前连接的**制品 DATA 帧数**与
   **含制品 DATA 的套接字写入次数**（经同连接上的 `/__stats` 流查询），
   并提供已完成文件的下载入口。

## 目录结构

```
.
├── docker-compose.yml        # sender + receiver 两个服务
├── sender/
│   ├── Dockerfile
│   ├── requirements.txt      # h2
│   ├── generate_files.py     # 生成两份 >64KiB 文件 + manifest.json
│   └── h2_server.py          # h2c 发送端：双窗口限量读盘、连接级攒批发送、/__stats 统计
├── receiver/
│   ├── Dockerfile
│   ├── requirements.txt      # flask + h2
│   ├── h2_client.py          # h2c 接收端：单连接多流、64KiB/流缓冲、暂停/继续/取消、统计查询
│   ├── app.py                # Flask 联调页与 JSON API
│   └── templates/index.html  # 状态面板（自动 1s 轮询，含帧数/写入次数统计）
└── tests/
    ├── e2e_test.py           # 49 项端到端断言
    └── frame_stress_test.py  # 帧级单连接验证 + 攒批统计 + 4 路并发/取消压力测试
```

## 用 docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:5000
```

- `sender` 监听容器内 8080（h2c，不对宿主机暴露）；
- `receiver` 监听 5000 并映射到宿主机，页面与 API 都在这里。

页面操作顺序建议：

1. 点 **启动演示（同一连接开两路）**；
2. 观察流 3 缓冲撑到 65,536、流接收窗口余量变 0，而流 1 已完成、哈希一致；
3. 点流 3 的 **继续（沿原流收齐）**，文件收齐后 SHA-256 显示一致，可下载；
4. 复位后再启动，点流 3 的 **取消（RST_STREAM）**，再用顶部
   **同连接新开 file-a/file-b 流**，验证连接未断、新流可完整下载。

## 本机不使用 Docker 运行

需要 Python 3.11+，并安装 `h2`、`flask`：

```bash
pip install -r sender/requirements.txt -r receiver/requirements.txt

# 终端 1：发送端
export H2DEMO_DATA_DIR=/tmp/h2demo-data H2DEMO_SENDER_HOST=127.0.0.1 H2DEMO_SENDER_PORT=8080
python sender/generate_files.py
python sender/h2_server.py

# 终端 2：接收端 + 页面
export H2DEMO_SENDER_HOST=127.0.0.1 H2DEMO_SENDER_PORT=8080 \
       H2DEMO_DOWNLOAD_DIR=/tmp/h2demo-downloads
python receiver/app.py
# 打开 http://localhost:5000
```

## 运行测试

```bash
# 端到端（自动起停发送端，含 Flask API 冒烟与攒批统计，49 项断言）
python tests/e2e_test.py

# 帧级抓包 + 攒批统计 + 4 路并发取消压力测试
python tests/frame_stress_test.py
```

## HTTP API 速览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/start` | 单连接开两路（file-a 自动 / file-b 暂停） |
| `POST` | `/api/resume/<stream_id>` | 继续暂停流，沿原流收齐并校验 |
| `POST` | `/api/cancel/<stream_id>` | RST_STREAM 取消，释放缓冲/句柄，连接保持 |
| `POST` | `/api/open` | body `{"file_name":"file-a"}`，同连接新开一路 |
| `POST` | `/api/reset` | 关闭连接、清空所有流，下次启动重新建连 |
| `GET` | `/api/status` | 全部流状态 + 当前连接的发送端统计（`sender_stats`）与事件日志 |
| `GET` | `/download/<stream_id>` | 下载该流落盘的完整文件 |

另外，发送端在同一条 h2 连接上提供 `GET /__stats`：返回本连接累计的
`data_frames`（制品 DATA 帧数）、`data_writes`（含制品 DATA 的套接字写入次数）、
`read_unsent` / `read_unsent_peak` / `max_unsent`（已读未发正文及其峰值与上限）。
接收端的 `/api/status` 会在当前连接上查询并随页面展示。

## 关键设计说明

- **每流 64 KiB 上限怎么保证**：接收端在 h2 握手时下发
  `SETTINGS_INITIAL_WINDOW_SIZE = 65536`（仅对之后新建的流生效），
  暂停期间不调用 `acknowledge_received_data`，对端的可发送配额随 DATA 递减到 0。
- **连接窗口为何是 1 MiB**：连接级接收窗口为多路共享，必须大于单流上限，
  否则两路会互相挤占配额；单路 64 KiB 的约束仍完全由流窗口保证。
- **发送端双窗口取 min**：每轮先读
  `outbound_flow_control_window`（连接级）与 `local_flow_control_window(id)`（流级），
  按二者最小值决定本次 `read()` 的块大小，窗口为 0 时释放锁、
  等待 `WindowUpdated` 事件唤醒。
- **攒批发送（一次写入多帧）**：发送线程读到的正文不直接写套接字，而是进入
  连接级发送队列；攒满 64 KiB 或文件读完时，才把队列里的正文逐块
  `send_data` 并**一次 `sendall` 写出多帧**。新连接只下载一份 file-a 时，
  含制品 DATA 的套接字写入次数不超过制品 DATA 帧数的一半（测试断言）。
- **已读未发 ≤ 64 KiB 怎么保证**：每条连接维护 `read_unsent` 计数，
  读盘前先按「窗口 + 剩余攒批额度」预留额度（读盘在锁外进行，
  收帧线程此时仍可处理 `WINDOW_UPDATE` 与 `RST_STREAM`），
  队列与在途读盘的合计被硬性限制在 64 KiB 以内。
- **窗口只够发一部分**：flush 时按当前双窗口逐块发送，窗口不足一块时
  把该块拆成两帧、先发可发的部分，剩余留在队列等 `WINDOW_UPDATE`，
  让对端持续收到正文并归还窗口。
- **取消的释放语义**：发送端收到 `RST_STREAM` 后，先把该流在发送队列里
  尚未交给套接字的正文丢弃（不计入窗口、不占内存），再停止该流线程、
  关闭文件句柄；接收端清空 `bytearray` 缓冲、关闭落盘句柄，
  连接与其余流不受影响，其余流照常下载并核对 SHA-256。
- **统计口径**：`data_frames` 统计每次为 `/files/...` 流调用 `send_data`
  产生的 DATA 帧（一帧一计）；`data_writes` 统计含有至少一帧制品 DATA 的
  套接字写入（一次攒批 flush 计一次）。`/__stats` 响应本身与控制帧
  （HEADERS/WINDOW_UPDATE 等）均不计入。
- **窗口读数口径**：接收端页面的「流接收窗口余量」读取 h2 流对象的
  `inbound_flow_control_window`（接收视角）；注意 h2 的
  `local_flow_control_window()` 是发送视角的出站窗口，二者含义不同。
