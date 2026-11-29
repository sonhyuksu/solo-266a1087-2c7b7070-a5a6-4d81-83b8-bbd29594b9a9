#!/usr/bin/env python3
"""HTTP/2 明文(h2c)发送端。

职责：
- 在一条 TCP 连接上提供 h2 服务，多路复用任意数量的流；
- 按「连接级接收窗口」和「流级接收窗口」的最小值限量读文件、发 DATA；
- 对端停读导致窗口耗尽时，发送线程阻塞等待 WINDOW_UPDATE，
  同一连接上的其它流仍可独立收发、完整下载；
- 收到 RST_STREAM 时立即停止该流，关闭文件句柄并释放缓冲，连接保持可用。

仅用于内网联调，无 TLS(明文 h2c，带连接前导)。
"""
from __future__ import annotations

import json
import logging
import os
import socket
import threading

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.events import (
    ConnectionTerminated,
    RequestReceived,
    StreamReset,
    WindowUpdated,
)
from h2.exceptions import StreamClosedError

LOG = logging.getLogger("sender")

# 单次 send() 的最大块大小，不超过 SETTINGS_MAX_FRAME_SIZE 默认值
SEND_CHUNK = 16_384


class StreamSender(threading.Thread):
    """单条流的发送线程：受流控窗口约束地把文件推给对端。"""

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

    def _wait_for_window(self, need: int) -> bool:
        """持锁调用：阻塞直到两个窗口都 >= need；返回 False 表示应中止。"""
        while self._available_window() < need:
            self._holder.lock.release()
            try:
                self._wakeup.wait(timeout=0.5)
                self._wakeup.clear()
            finally:
                self._holder.lock.acquire()
            if self._holder.closed or self._canceled:
                return False
        return True

    def run(self) -> None:
        stream_id = self.stream_id
        sent = 0
        total = self._spec["size"]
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
                self._holder.conn.send_headers(stream_id, headers)
                self._holder.flush()

            while sent < total:
                if self._canceled:
                    LOG.info("stream %s canceled, stop sending", stream_id)
                    return

                with self._holder.lock:
                    if self._holder.closed:
                        return
                    # 窗口耗尽（对端暂停消费且未回 WINDOW_UPDATE）时在此阻塞，
                    # 不占 CPU，也不会影响连接上其它流的收发线程
                    if not self._wait_for_window(1):
                        return
                    budget = min(SEND_CHUNK, self._available_window(),
                                 total - sent)

                # 按窗口限量读文件：窗口之外不预读，避免发送端无谓缓冲
                chunk = fh.read(budget)
                if not chunk:
                    break

                with self._holder.lock:
                    if self._holder.closed:
                        return
                    if not self._wait_for_window(len(chunk)):
                        return
                    end_stream = (sent + len(chunk)) >= total
                    try:
                        self._holder.conn.send_data(
                            stream_id, chunk, end_stream=end_stream
                        )
                    except StreamClosedError:
                        LOG.info("stream %s closed by peer while sending",
                                 stream_id)
                        self._canceled = True
                        return
                    self._holder.flush()
                sent += len(chunk)
            LOG.info("stream %s finished, sent %s/%s bytes",
                     stream_id, sent, total)
        except Exception:
            LOG.exception("stream %s failed", stream_id)
            with self._holder.lock:
                if not self._holder.closed:
                    try:
                        self._holder.conn.reset_stream(
                            stream_id, error_code=ErrorCodes.INTERNAL_ERROR
                        )
                        self._holder.flush()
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

    def flush(self) -> None:
        """把 h2 缓冲的全部字节刷到 socket，调用方须持有 lock。"""
        data = self.conn.data_to_send()
        if data:
            self.sock.sendall(data)

    def stream_finished(self, stream_id: int) -> None:
        with self.lock:
            self._senders.pop(stream_id, None)

    def run(self) -> None:
        self.conn.initiate_connection()
        with self.lock:
            self.flush()
        try:
            while not self.closed:
                data = self.sock.recv(65535)
                if not data:
                    break
                with self.lock:
                    events = self.conn.receive_data(data)
                    for event in events:
                        self._handle(event)
                    self.flush()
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
            sender = self._senders.get(event.stream_id)
            if sender is not None:
                sender.wake()
        elif isinstance(event, StreamReset):
            sender = self._senders.pop(event.stream_id, None)
            if sender is not None:
                # 对端取消：停发送线程、释放文件句柄，连接本身不动
                sender.cancel()
            LOG.info("stream %s reset by peer, connection stays open",
                     event.stream_id)
        elif isinstance(event, ConnectionTerminated):
            self.closed = True
        # RemoteSettingsChanged 无需处理：h2 收到 SETTINGS 时自动回 ACK

    def _on_request(self, event: RequestReceived) -> None:
        stream_id = event.stream_id
        headers = {k: v for k, v in event.headers}
        path = headers.get(":path", "")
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

    def _shutdown(self) -> None:
        with self.lock:
            if self.closed:
                return
            self.closed = True
            for sender in list(self._senders.values()):
                sender.cancel()
        for sender in list(self._senders.values()):
            sender.join(timeout=2)
        try:
            self.sock.close()
        except OSError:
            pass
        LOG.info("connection closed, %s stream(s) cleaned up", len(self._senders))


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
