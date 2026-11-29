#!/usr/bin/env python3
"""HTTP/2 明文(h2c)发送端。

职责：
- 在一条 TCP 连接上提供 h2 服务，多路复用任意数量的流；
- 按「连接级接收窗口」和「流级接收窗口」的最小值限量读文件、发 DATA；
- 攒批发送：制品 DATA 帧先进入连接级发送队列，一次套接字写入可携带
  多帧；每条连接「已读未发」的制品正文合计不超过 64 KiB；
- 窗口只够发一部分时，先发出可发送的正文（必要时把一块正文拆成两帧），
  让对端继续归还窗口；
- 读盘/攒批期间收帧线程照常处理 WINDOW_UPDATE 与 RST_STREAM；
  取消后丢弃该流尚未交给套接字的正文，其余流不受影响；
- 对端停读导致窗口耗尽时，发送线程阻塞等待 WINDOW_UPDATE，
  同一连接上的其它流仍可独立收发、完整下载；
- 在同一连接上响应 GET /__stats，返回本连接的制品 DATA 帧数与
  含制品 DATA 的套接字写入次数，供联调页展示。

仅用于内网联调，无 TLS(明文 h2c，带连接前导)。
"""
from __future__ import annotations

import json
import logging
import os
import socket
import threading
from collections import deque

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.events import (
    ConnectionTerminated,
    RequestReceived,
    StreamReset,
    WindowUpdated,
)
from h2.exceptions import FlowControlError, StreamClosedError

LOG = logging.getLogger("sender")

# 单帧 DATA 的最大块大小，不超过 SETTINGS_MAX_FRAME_SIZE 默认值
SEND_CHUNK = 16_384
# 每条连接「已读未发」的制品正文上限：攒批发送的内存预算
MAX_UNSENT = 64 * 1024
# 统计入口：在同一 h2 连接上查询本连接的累计发送计数
STATS_PATH = "/__stats"


class PendingData:
    """连接级发送队列里的一块制品正文（尚未交给套接字）。"""

    __slots__ = ("stream_id", "data", "end_stream")

    def __init__(self, stream_id: int, data: bytes, end_stream: bool) -> None:
        self.stream_id = stream_id
        self.data = data
        self.end_stream = end_stream


class StreamSender(threading.Thread):
    """单条流的发送线程：受流控窗口与攒批额度约束地把文件推给对端。"""

    def __init__(self, conn_holder: "H2ConnectionHandler", stream_id: int,
                 file_name: str, spec: dict) -> None:
        super().__init__(name=f"sender-stream-{stream_id}", daemon=True)
        self._holder = conn_holder
        self.stream_id = stream_id
        self._file_name = file_name
        self._spec = spec
        self._wakeup = threading.Event()
        self._canceled = False

    def wake(self) -> None:
        """收到 WINDOW_UPDATE / RST_STREAM 等事件时唤醒。"""
        self._wakeup.set()

    def cancel(self) -> None:
        self._canceled = True
        self._wakeup.set()

    def _available_window(self) -> int:
        """连接级窗口与流级窗口的最小值；调用方须持有连接锁。"""
        conn_window = self._holder.conn.outbound_flow_control_window
        stream_window = self._holder.conn.local_flow_control_window(self.stream_id)
        return min(conn_window, stream_window)

    def _wait_locked(self) -> None:
        """持锁调用：释放锁等待唤醒（带超时兜底），返回时已重新持锁。"""
        self._holder.lock.release()
        try:
            self._wakeup.wait(timeout=0.5)
            self._wakeup.clear()
        finally:
            self._holder.lock.acquire()

    def _reserve_locked(self, remaining: int) -> int:
        """持锁调用：等到「窗口 + 攒批额度」允许再读至少 1 字节，返回预留额度。

        返回 0 表示连接关闭或本流被取消，应中止。等待前先把队列里已攒的
        正文发给对端，让对端继续归还窗口；预留额度计入 read_unsent，
        保证全连接「已读未发」合计不超过 MAX_UNSENT。
        """
        while not self._holder.closed and not self._canceled:
            room = MAX_UNSENT - self._holder.read_unsent
            if room > 0:
                try:
                    window = self._available_window()
                except StreamClosedError:
                    return 0
                if window > 0:
                    budget = min(SEND_CHUNK, window, remaining, room)
                    self._holder.read_unsent += budget
                    if self._holder.read_unsent > self._holder.read_unsent_peak:
                        self._holder.read_unsent_peak = self._holder.read_unsent
                    return budget
            # 窗口耗尽或攒批额度已满：先把队列里的正文发出去再等待
            self._holder.flush_pending()
            self._wait_locked()
        return 0

    def run(self) -> None:
        stream_id = self.stream_id
        total = self._spec["size"]
        read_total = 0
        fh = None
        try:
            fh = open(self._spec["path"], "rb")
            headers = [
                (":status", "200"),
                ("content-type", "application/octet-stream"),
                ("content-length", str(total)),
                ("x-file-name", self._file_name),
                ("x-sha256", self._spec["sha256"]),
            ]
            with self._holder.lock:
                if self._holder.closed:
                    return
                self._holder.conn.send_headers(
                    stream_id, headers, end_stream=(total == 0)
                )
                self._holder.flush_control()

            while read_total < total:
                if self._canceled:
                    LOG.info("stream %s canceled, stop sending", stream_id)
                    return
                with self._holder.lock:
                    budget = self._reserve_locked(total - read_total)
                    if budget <= 0:
                        return
                try:
                    # 锁外读盘：收帧线程此时仍可处理 WINDOW_UPDATE / RST_STREAM
                    chunk = fh.read(budget)
                except OSError:
                    with self._holder.lock:
                        self._holder.read_unsent -= budget
                    raise
                with self._holder.lock:
                    # 预留额度按实际读到的字节数结算
                    self._holder.read_unsent -= budget - len(chunk)
                    if not chunk:
                        break
                    if self._holder.closed or self._canceled:
                        # 取消：刚读出的正文直接丢弃，不进发送队列
                        self._holder.read_unsent -= len(chunk)
                        LOG.info("stream %s canceled, %d byte(s) just read "
                                 "discarded", stream_id, len(chunk))
                        return
                    read_total += len(chunk)
                    end = read_total >= total
                    self._holder.enqueue(PendingData(stream_id, chunk, end))
                    # 攒满 64 KiB 或文件读完：一次套接字写入把多帧一起发出
                    if self._holder.read_unsent >= MAX_UNSENT or end:
                        self._holder.flush_pending()

            # 等本流队列里的正文全部交给套接字再收尾
            with self._holder.lock:
                while (not self._holder.closed and not self._canceled
                       and self._holder.stream_has_pending(stream_id)):
                    self._holder.flush_pending()
                    if self._holder.stream_has_pending(stream_id):
                        self._wait_locked()
            if not self._canceled:
                LOG.info("stream %s finished, sent %s/%s bytes",
                         stream_id, read_total, total)
        except Exception:
            LOG.exception("stream %s failed", stream_id)
            with self._holder.lock:
                self._holder.drop_pending(stream_id)
                if not self._holder.closed:
                    try:
                        self._holder.conn.reset_stream(
                            stream_id, error_code=ErrorCodes.INTERNAL_ERROR
                        )
                        self._holder.flush_control()
                    except Exception:
                        LOG.exception("failed to reset stream %s", stream_id)
        finally:
            if fh is not None:
                fh.close()
                LOG.info("file handle of stream %s closed", stream_id)
            self._holder.stream_finished(stream_id)


class H2ConnectionHandler(threading.Thread):
    """一条 TCP 连接一个线程，负责收帧；DATA 的发送在各流线程中完成。"""

    def __init__(self, sock: socket.socket, manifest: dict) -> None:
        super().__init__(name=f"h2-conn", daemon=True)
        self.sock = sock
        self.manifest = manifest
        config = H2Configuration(
            client_side=False,
            header_encoding="utf-8",
            validate_outbound_headers=False,
            normalize_outbound_headers=True,
        )
        self.conn = H2Connection(config=config)
        self.lock = threading.RLock()
        self._senders: dict[int, StreamSender] = {}
        self.closed = False
        self._cleaned = False
        # 连接级发送队列：已读盘但尚未交给套接字的制品正文
        self._pending: deque[PendingData] = deque()
        # read_unsent：全连接「已读未发」的制品正文合计（含读盘预留额度）
        self.read_unsent = 0
        self.read_unsent_peak = 0
        # 本连接累计统计：制品 DATA 帧数 / 含制品 DATA 的套接字写入次数
        self.stats_data_frames = 0
        self.stats_data_writes = 0

    # ------------------------------------------------------------------ 发送
    def flush_control(self) -> None:
        """只发 h2 控制帧（HEADERS/SETTINGS/WINDOW_UPDATE/RST 等）。

        不动制品发送队列，避免把正在攒的批拆小。调用方须持有 lock。
        """
        data = self.conn.data_to_send()
        if data:
            self.sock.sendall(data)

    def enqueue(self, pend: PendingData) -> None:
        self._pending.append(pend)

    def stream_has_pending(self, stream_id: int) -> bool:
        return any(p.stream_id == stream_id for p in self._pending)

    def flush_pending(self) -> None:
        """把发送队列里的制品正文尽量写给对端：一次调用至多一次套接字写入。

        窗口只够发一部分时发出可发送的部分（必要时把一块正文拆成两帧），
        剩余部分留在队列里等 WINDOW_UPDATE；流之间的先后顺序保持不变。
        调用方须持有 lock。
        """
        frames = 0
        if self._pending and not self.closed:
            keep: deque[PendingData] = deque()
            while self._pending:
                pend = self._pending.popleft()
                try:
                    window = min(
                        self.conn.outbound_flow_control_window,
                        self.conn.local_flow_control_window(pend.stream_id),
                    )
                except StreamClosedError:
                    window = 0
                if window <= 0:
                    # 窗口不足：留在队列里等 WINDOW_UPDATE，先看后面的流
                    keep.append(pend)
                    continue
                size = min(len(pend.data), window)
                end = pend.end_stream and size == len(pend.data)
                try:
                    self.conn.send_data(
                        pend.stream_id, pend.data[:size], end_stream=end
                    )
                except StreamClosedError:
                    # 流已被关闭：丢弃该块正文
                    self.read_unsent -= len(pend.data)
                    continue
                except FlowControlError:
                    keep.append(pend)
                    continue
                frames += 1
                self.stats_data_frames += 1
                self.read_unsent -= size
                if size < len(pend.data):
                    keep.append(
                        PendingData(pend.stream_id, pend.data[size:],
                                    pend.end_stream)
                    )
            self._pending = keep
        data = self.conn.data_to_send()
        if data:
            self.sock.sendall(data)
            if frames:
                # 这次套接字写入里含有制品 DATA 帧
                self.stats_data_writes += 1
        if frames:
            LOG.debug("flushed %d DATA frame(s) in one write, "
                      "read_unsent=%d", frames, self.read_unsent)

    def drop_pending(self, stream_id: int) -> int:
        """丢弃某条流尚未交给套接字的正文；返回丢弃的字节数。调用方须持锁。"""
        dropped = sum(len(p.data) for p in self._pending
                      if p.stream_id == stream_id)
        if dropped:
            self._pending = deque(p for p in self._pending
                                  if p.stream_id != stream_id)
            self.read_unsent -= dropped
        return dropped

    def stream_finished(self, stream_id: int) -> None:
        with self.lock:
            self._senders.pop(stream_id, None)

    # ------------------------------------------------------------------ 收帧
    def run(self) -> None:
        self.conn.initiate_connection()
        with self.lock:
            self.flush_control()
        try:
            while not self.closed:
                data = self.sock.recv(65535)
                if not data:
                    break
                with self.lock:
                    events = self.conn.receive_data(data)
                    for event in events:
                        self._handle(event)
                    self.flush_control()
        except OSError:
            pass
        except Exception:
            LOG.exception("connection loop error")
        finally:
            self._shutdown()

    def _handle(self, event) -> None:
        if isinstance(event, RequestReceived):
            self._on_request(event)
        elif isinstance(event, WindowUpdated):
            # 连接级(流0)或流级窗口变化都可能让等待中的发送线程继续
            for sender in self._senders.values():
                sender.wake()
        elif isinstance(event, StreamReset):
            # 对端取消：丢弃该流尚未交给套接字的正文，停发送线程、释放句柄
            dropped = self.drop_pending(event.stream_id)
            sender = self._senders.pop(event.stream_id, None)
            if sender is not None:
                sender.cancel()
            LOG.info("stream %s reset by peer, dropped %d unsent byte(s), "
                     "connection stays open", event.stream_id, dropped)
        elif isinstance(event, ConnectionTerminated):
            self.closed = True
        # RemoteSettingsChanged 无需处理：h2 收到 SETTINGS 时自动回 ACK

    def _on_request(self, event: RequestReceived) -> None:
        stream_id = event.stream_id
        headers = {k: v for k, v in event.headers}
        path = headers.get(":path", "")
        if path == STATS_PATH:
            self._on_stats_request(stream_id)
            return
        # 仅接受 /files/<name> 形式
        prefix = "/files/"
        file_name = path[len(prefix):] if path.startswith(prefix) else ""
        spec = self.manifest["files"].get(file_name)
        if spec is None:
            self.conn.send_headers(
                stream_id,
                [(":status", "404"), ("content-length", "0")],
                end_stream=True,
            )
            return
        LOG.info("serving %s on stream %s", file_name, stream_id)
        sender = StreamSender(self, stream_id, file_name, spec)
        self._senders[stream_id] = sender
        sender.start()

    def _on_stats_request(self, stream_id: int) -> None:
        """在同一连接上汇报本连接的累计发送统计（JSON，不计入制品统计）。"""
        body = json.dumps({
            "data_frames": self.stats_data_frames,
            "data_writes": self.stats_data_writes,
            "read_unsent": self.read_unsent,
            "read_unsent_peak": self.read_unsent_peak,
            "max_unsent": MAX_UNSENT,
        }).encode("utf-8")
        try:
            self.conn.send_headers(
                stream_id,
                [(":status", "200"),
                 ("content-type", "application/json"),
                 ("content-length", str(len(body)))],
            )
            self.conn.send_data(stream_id, body, end_stream=True)
        except (StreamClosedError, FlowControlError):
            LOG.info("cannot serve stats on stream %s", stream_id)
            try:
                self.conn.reset_stream(
                    stream_id, error_code=ErrorCodes.INTERNAL_ERROR
                )
            except Exception:
                pass
        self.flush_control()

    # ------------------------------------------------------------------ 收尾
    def _shutdown(self) -> None:
        with self.lock:
            if self._cleaned:
                return
            self._cleaned = True
            self.closed = True
            for sender in list(self._senders.values()):
                sender.cancel()
        for sender in list(self._senders.values()):
            sender.join(timeout=2)
        with self.lock:
            dropped = sum(len(p.data) for p in self._pending)
            self._pending.clear()
            self.read_unsent = 0
        try:
            self.sock.close()
        except OSError:
            pass
        LOG.info("connection closed, %s stream(s) cleaned up, "
                 "%d unsent byte(s) dropped",
                 len(self._senders), dropped)


def serve(host: str, port: int, data_dir: str) -> None:
    with open(os.path.join(data_dir, "manifest.json"), "r", encoding="utf-8") as fh:
        manifest = json.load(fh)
    logging.basicConfig(
        level=os.environ.get("H2DEMO_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(16)
    LOG.info("h2c sender listening on %s:%s, files=%s",
             host, port, sorted(manifest["files"]))
    try:
        while True:
            sock, addr = srv.accept()
            LOG.info("new connection from %s", addr)
            H2ConnectionHandler(sock, manifest).start()
    except KeyboardInterrupt:
        pass
    finally:
        srv.close()


if __name__ == "__main__":
    serve(
        host=os.environ.get("H2DEMO_SENDER_HOST", "0.0.0.0"),
        port=int(os.environ.get("H2DEMO_SENDER_PORT", "8080")),
        data_dir=os.environ.get("H2DEMO_DATA_DIR", os.path.dirname(os.path.abspath(__file__))),
    )
