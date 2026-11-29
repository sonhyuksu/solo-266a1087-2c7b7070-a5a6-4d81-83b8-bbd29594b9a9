#!/usr/bin/env python3
"""HTTP/2 明文(h2c)接收端：单连接多流的流控演示客户端。

核心规则：
- 整个演示复用一条 TCP/h2 连接，所有文件下载都在该连接上以不同流并发；
- 接收端每条流最多暂存 64 KiB「未消费正文」。未消费即未向对端
  acknowledge_received_data，对端受流级窗口约束不会多发；
- 一路流从暂停状态开始：DATA 只进缓冲、不写盘、不回 WINDOW_UPDATE，
  流窗口耗尽后发送端在该流上阻塞，但连接与其它流不受影响；
- 「继续」沿原流消费缓冲并补齐后续 DATA，最终做整文件 SHA-256 校验；
- 「取消」对该流发 RST_STREAM，释放缓冲与文件句柄，连接仍可开新流下载；
- 可随时在当前连接上向发送端查询统计（GET /__stats）：本连接已发送的
  制品 DATA 帧数与含制品 DATA 的套接字写入次数。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import socket
import threading
import time
from dataclasses import dataclass, field

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    ResponseReceived,
    StreamEnded,
    StreamReset,
    WindowUpdated,
)
from h2.exceptions import StreamClosedError
from h2.settings import SettingCodes

LOG = logging.getLogger("receiver")

# 每路流允许暂存的未消费正文上限
MAX_BUFFERED = 64 * 1024
# 连接级接收窗口：多路共享，须大于单流上限，单流的 64KiB 约束由流窗口保证
CONNECTION_WINDOW = 1024 * 1024
# 演示用的两份文件
DEMO_FILES = ("file-a", "file-b")
# 发送端统计查询入口（与文件下载复用同一条 h2 连接）
STATS_PATH = "/__stats"


@dataclass
class StreamState:
    stream_id: int
    file_name: str
    # 运行态：收到的 DATA 立即消费（写盘 + 回 WINDOW_UPDATE）
    paused: bool = False
    # 未消费正文：暂停期间到达、尚未 acknowledge 的 DATA
    buffered: bytearray = field(default_factory=bytearray)
    consumed: int = 0
    total: int | None = None
    expected_sha256: str | None = None
    status: str = "open"          # open | completed | canceled | failed
    sha256_match: bool | None = None
    output_path: str | None = None
    error: str | None = None
    ended: bool = False           # 对端已发 END_STREAM（暂停态下数据可能仍在缓冲）
    _fh: object = None
    _hasher: object = None

    def snapshot(self, receiver_window: int) -> dict:
        return {
            "stream_id": self.stream_id,
            "file_name": self.file_name,
            "paused": self.paused,
            "status": self.status,
            "consumed": self.consumed,
            "buffered": len(self.buffered),
            "max_buffered": MAX_BUFFERED,
            "total": self.total,
            "expected_sha256": self.expected_sha256,
            "sha256_match": self.sha256_match,
            "output_path": self.output_path,
            "error": self.error,
            "receiver_window_remaining": receiver_window,
        }


class H2ClientManager:
    """单条 h2 连接的管理器；线程模型：1 个读帧线程 + Flask 工作线程调用动作。"""

    def __init__(self, host: str, port: int, download_dir: str) -> None:
        self._host = host
        self._port = port
        self._download_dir = download_dir
        os.makedirs(download_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._wakeup = threading.Event()
        self._conn: H2Connection | None = None
        self._sock: socket.socket | None = None
        self._reader: threading.Thread | None = None
        self._streams: dict[int, StreamState] = {}
        self._next_stream_id = 1
        self._connected = False
        self._connect_error: str | None = None
        self._log: list[str] = []
        self._demo_started = False
        # 统计查询流：stream_id -> {"buf", "event", "result"}
        self._stats_streams: dict[int, dict] = {}
        self._last_stats: dict | None = None

    # ------------------------------------------------------------------ 日志
    def _note(self, msg: str) -> None:
        line = f"{time.strftime('%H:%M:%S')} {msg}"
        LOG.info(msg)
        with self._lock:
            self._log.append(line)
            del self._log[:-200]

    def logs(self) -> list[str]:
        with self._lock:
            return list(self._log)

    # ------------------------------------------------------------------ 连接
    def _ensure_connection(self) -> None:
        """调用方须持锁。建立 TCP + h2 连接，流窗口 64 KiB、连接窗口 1 MiB。"""
        if self._connected and self._sock is not None:
            return
        self._connect_error = None
        try:
            sock = socket.create_connection((self._host, self._port), timeout=5)
            sock.settimeout(None)
        except OSError as exc:
            self._connect_error = f"连接发送端 {self._host}:{self._port} 失败: {exc}"
            raise
        config = H2Configuration(
            client_side=True,
            header_encoding="utf-8",
            validate_outbound_headers=False,
            normalize_outbound_headers=True,
        )
        conn = H2Connection(config=config)
        conn.initiate_connection()
        # 让后续新建流的初始流窗口恰为 64 KiB（设置只影响之后打开的流），
        # 这样每路流最多暂存 64 KiB 未消费正文，由流级流控硬性保证
        conn.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: MAX_BUFFERED})
        # 连接级窗口抬高到 1 MiB：多路共享，避免与单流 64 KiB 上限互相挤占
        conn.increment_flow_control_window(CONNECTION_WINDOW - 65535, None)
        sock.sendall(conn.data_to_send())

        self._sock = sock
        self._conn = conn
        self._connected = True
        self._next_stream_id = 1
        self._reader = threading.Thread(
            target=self._read_loop, name="h2-reader", daemon=True
        )
        self._reader.start()
        self._note(f"已建立到 {self._host}:{self._port} 的单条 h2 连接，"
                   f"初始流窗口={MAX_BUFFERED}，连接窗口={CONNECTION_WINDOW}")

    def _flush_locked(self) -> None:
        data = self._conn.data_to_send()
        if data:
            self._sock.sendall(data)

    # ------------------------------------------------------------------ 开流
    def _open_stream_locked(self, file_name: str, paused: bool) -> int:
        stream_id = self._next_stream_id
        self._next_stream_id += 2
        state = StreamState(stream_id=stream_id, file_name=file_name, paused=paused)
        if not paused:
            # 运行态：立即打开落盘文件句柄并开始增量哈希
            state.output_path = os.path.join(
                self._download_dir, f"stream-{stream_id}-{file_name}"
            )
            state._fh = open(state.output_path, "wb")
            state._hasher = hashlib.sha256()
        self._streams[stream_id] = state
        self._conn.send_headers(
            stream_id,
            [
                (":method", "GET"),
                (":path", f"/files/{file_name}"),
                (":scheme", "http"),
                (":authority", f"{self._host}:{self._port}"),
            ],
            end_stream=True,
        )
        self._flush_locked()
        self._note(f"流 {stream_id} 请求 {file_name}（"
                   f"{'暂停启动' if paused else '自动消费'}）")
        return stream_id

    def start_demo(self) -> dict:
        """在同一条连接上开两路：file-a 自动消费，file-b 暂停启动。"""
        with self._lock:
            if self._demo_started:
                return self._status_locked()
            self._ensure_connection()
            self._open_stream_locked(DEMO_FILES[0], paused=False)
            self._open_stream_locked(DEMO_FILES[1], paused=True)
            self._demo_started = True
            return self._status_locked()

    def open_stream(self, file_name: str) -> dict:
        """取消后验证连接仍可用：在同一连接上再开一路新流。"""
        with self._lock:
            if file_name not in DEMO_FILES:
                raise ValueError(f"未知文件 {file_name}")
            self._ensure_connection()
            stream_id = self._open_stream_locked(file_name, paused=False)
            state = self._streams[stream_id]
            return state.snapshot(
                self._stream_inbound_window_locked(state)
            )

    # ------------------------------------------------------------------ 动作
    def resume(self, stream_id: int) -> dict:
        """继续一路暂停的流：先消费已缓冲数据，再沿原流接收剩余部分。"""
        with self._lock:
            state = self._streams.get(stream_id)
            if state is None:
                raise KeyError(stream_id)
            if not state.paused:
                return self._status_locked()
            state.paused = False
            state.output_path = os.path.join(
                self._download_dir, f"stream-{stream_id}-{state.file_name}"
            )
            state._fh = open(state.output_path, "wb")
            state._hasher = hashlib.sha256()
            self._note(f"流 {stream_id} 继续：先消费缓冲 {len(state.buffered)} 字节")
            self._consume_buffer_locked(state)
            # 暂停期间对端可能已经发完 END_STREAM，直接收尾
            if state.ended and state.status == "open":
                self._finalize_locked(state)
            return self._status_locked()

    def cancel(self, stream_id: int) -> dict:
        """取消一路流：RST_STREAM + 释放缓冲和文件句柄，连接保持。"""
        with self._lock:
            state = self._streams.get(stream_id)
            if state is None:
                raise KeyError(stream_id)
            if state.status != "open":
                # 已完成或已取消的流不能再取消
                return self._status_locked()
            try:
                self._conn.reset_stream(stream_id, error_code=ErrorCodes.CANCEL)
                self._flush_locked()
            except StreamClosedError:
                pass
            self._release_stream_locked(state, canceled=True)
            self._note(f"流 {stream_id} 已取消：RST_STREAM 已发送，缓冲/句柄已释放，"
                       f"连接保持可用")
            return self._status_locked()

    def reset_demo(self) -> dict:
        """彻底复位：关连接、释放所有流，下一次 start_demo 会新建连接。"""
        with self._lock:
            self._teardown_locked()
            self._streams.clear()
            self._demo_started = False
            self._note("演示已复位")
            return self._status_locked()

    # ------------------------------------------------------------------ 统计
    def fetch_stats(self, timeout: float = 2.0) -> dict | None:
        """在当前 h2 连接上向发送端查询统计（同连接新开一路 /__stats）。

        返回当前连接的制品 DATA 帧数、含制品 DATA 的套接字写入次数等；
        未连接返回 None，超时/失败时回退到本连接最近一次成功的结果。
        """
        with self._lock:
            if not self._connected or self._conn is None:
                return None
            stream_id = self._next_stream_id
            self._next_stream_id += 2
            entry = {"buf": bytearray(), "event": threading.Event(),
                     "result": None}
            self._stats_streams[stream_id] = entry
            try:
                self._conn.send_headers(
                    stream_id,
                    [
                        (":method", "GET"),
                        (":path", STATS_PATH),
                        (":scheme", "http"),
                        (":authority", f"{self._host}:{self._port}"),
                    ],
                    end_stream=True,
                )
                self._flush_locked()
            except Exception as exc:
                self._stats_streams.pop(stream_id, None)
                self._note(f"查询发送端统计失败: {exc}")
                return self._last_stats
        # 锁外等待响应：读帧线程需要拿锁投递统计流的数据
        entry["event"].wait(timeout)
        with self._lock:
            self._stats_streams.pop(stream_id, None)
            result = entry["result"]
            if result is None:
                self._note("查询发送端统计超时")
                return self._last_stats
            self._last_stats = result
            return result

    def _release_stream_locked(self, state: StreamState, canceled: bool) -> None:
        if state._fh is not None:
            state._fh.close()
            state._fh = None
        buffered_len = len(state.buffered)
        state.buffered.clear()
        state._hasher = None
        if canceled:
            state.status = "canceled"
        self._note(f"流 {state.stream_id} 释放 {buffered_len} 字节缓冲"
                   + ("及文件句柄" if canceled else ""))

    def _teardown_locked(self) -> None:
        for state in self._streams.values():
            if state._fh is not None:
                state._fh.close()
                state._fh = None
        self._connected = False
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        self._sock = None
        self._conn = None
        # 连接已不属于当前会话：唤醒统计等待者，统计随连接一起失效
        for entry in self._stats_streams.values():
            entry["event"].set()
        self._stats_streams.clear()
        self._last_stats = None
        self._wakeup.set()

    # ------------------------------------------------------------------ 消费
    def _consume_buffer_locked(self, state: StreamState) -> None:
        """把缓冲 DATA 落盘、更新哈希，并按消费量回 WINDOW_UPDATE。

        调 h2 的 acknowledge_received_data 会同时补充连接级与流级接收窗口。
        """
        if not state.buffered:
            return
        payload = bytes(state.buffered)
        state.buffered.clear()
        state._fh.write(payload)
        state._fh.flush()
        state._hasher.update(payload)
        state.consumed += len(payload)
        self._conn.acknowledge_received_data(len(payload), state.stream_id)
        self._flush_locked()
        self._note(f"流 {state.stream_id} 消费 {len(payload)} 字节，"
                   f"累计 {state.consumed}，窗口已归还")

    def _finalize_locked(self, state: StreamState) -> None:
        """流正常结束后的收尾：关句柄、整文件 SHA-256 比对。"""
        if state._fh is not None:
            state._fh.close()
            state._fh = None
        digest = state._hasher.hexdigest() if state._hasher else ""
        state._hasher = None
        state.sha256_match = (
            state.expected_sha256 is not None
            and digest == state.expected_sha256
        )
        state.status = "completed"
        self._note(
            f"流 {state.stream_id} 完成：消费 {state.consumed} 字节，"
            f"SHA-256 {'一致' if state.sha256_match else '不一致'} "
            f"({digest[:16]}…)"
        )

    # ------------------------------------------------------------------ 读循环
    def _read_loop(self) -> None:
        while True:
            with self._lock:
                sock = self._sock
                conn = self._conn
            if sock is None:
                return
            try:
                data = sock.recv(65535)
            except OSError as exc:
                with self._lock:
                    self._connect_error = f"socket 读取失败: {exc}"
                    self._teardown_locked()
                return
            if not data:
                with self._lock:
                    self._connect_error = "对端关闭了连接"
                    self._teardown_locked()
                return
            with self._lock:
                if self._conn is None:
                    return
                try:
                    events = self._conn.receive_data(data)
                except Exception as exc:
                    self._connect_error = f"h2 解析失败: {exc}"
                    self._teardown_locked()
                    return
                for event in events:
                    try:
                        self._handle_event_locked(event)
                    except Exception:
                        LOG.exception("event handling failed: %s", event)
                try:
                    self._flush_locked()
                except OSError as exc:
                    self._connect_error = f"socket 写入失败: {exc}"
                    self._teardown_locked()
                    return

    def _handle_event_locked(self, event) -> None:
        if isinstance(event, ResponseReceived):
            if event.stream_id in self._stats_streams:
                return  # 统计流的响应头无需记录
            headers = {k: v for k, v in event.headers}
            state = self._streams.get(event.stream_id)
            if state is None:
                return
            state.total = int(headers.get("content-length", "0")) or None
            state.expected_sha256 = headers.get("x-sha256")
            status = headers.get(":status")
            if status != "200":
                state.status = "failed"
                state.error = f"发送端返回 HTTP {status}"
            self._note(f"流 {event.stream_id} 收到响应头 :status={status} "
                       f"大小={state.total}")
        elif isinstance(event, DataReceived):
            stats_entry = self._stats_streams.get(event.stream_id)
            if stats_entry is not None:
                # 统计流：正文入缓冲并归还窗口，等 END_STREAM 时解析
                stats_entry["buf"].extend(event.data)
                self._conn.acknowledge_received_data(
                    event.flow_controlled_length, event.stream_id
                )
                return
            state = self._streams.get(event.stream_id)
            if state is None or state.status in ("canceled",):
                return
            if state.paused:
                # 暂停：只暂存，不 ack，对端的流窗口随之收缩
                state.buffered.extend(event.data)
                if len(state.buffered) > MAX_BUFFERED:
                    # h2 流窗口本身会卡住对端，这里是兜底保护
                    state.error = "缓冲超过 64 KiB 上限"
                    LOG.error("stream %s buffer overflow", state.stream_id)
            else:
                state._fh.write(event.data)
                state._fh.flush()
                state._hasher.update(event.data)
                state.consumed += len(event.data)
                self._conn.acknowledge_received_data(
                    event.flow_controlled_length, event.stream_id
                )
        elif isinstance(event, StreamEnded):
            stats_entry = self._stats_streams.get(event.stream_id)
            if stats_entry is not None:
                try:
                    stats_entry["result"] = json.loads(
                        bytes(stats_entry["buf"]).decode("utf-8")
                    )
                except ValueError:
                    stats_entry["result"] = None
                stats_entry["event"].set()
                return
            state = self._streams.get(event.stream_id)
            if state is None or state.status == "canceled":
                return
            state.ended = True
            if state.paused:
                # 边暂停边收到了 END_STREAM：数据仍躺在缓冲里，等继续时消费
                self._note(f"流 {event.stream_id} 数据已到齐（暂停态），"
                           f"缓冲 {len(state.buffered)} 字节等待继续")
                return
            self._finalize_locked(state)
        elif isinstance(event, StreamReset):
            stats_entry = self._stats_streams.pop(event.stream_id, None)
            if stats_entry is not None:
                stats_entry["event"].set()
                return
            state = self._streams.get(event.stream_id)
            if state is not None and state.status != "canceled":
                self._release_stream_locked(state, canceled=True)
                state.error = f"对端重置流 (error_code={event.error_code})"
        elif isinstance(event, WindowUpdated):
            # 窗口变化仅用于唤醒可能的等待者；本客户端的发送动作都在锁内完成
            self._wakeup.set()
            self._wakeup.clear()
        elif isinstance(event, ConnectionTerminated):
            self._connect_error = (
                f"对端终止连接 (error_code={event.error_code})"
            )
            self._teardown_locked()

    def _stream_inbound_window_locked(self, state: StreamState) -> int:
        """本端作为接收方，该流还能接收多少 DATA（真正的流控余量）。

        注意 h2 的 local_flow_control_window() 是「出站」窗口（本端发送用），
        接收余量要读流对象上的 inbound_flow_control_window。
        """
        if self._conn is None or state.status in ("canceled", "completed"):
            return 0
        h2_stream = self._conn.streams.get(state.stream_id)
        if h2_stream is None:
            return 0
        return h2_stream.inbound_flow_control_window

    # ------------------------------------------------------------------ 状态
    def status(self) -> dict:
        """供页面轮询：先在当前连接上取发送端统计，再汇总本地状态。"""
        stats = self.fetch_stats()
        with self._lock:
            return self._status_locked(stats)

    def _status_locked(self, stats: dict | None = None) -> dict:
        """持锁调用：不触发统计查询（避免与读帧线程互相等待）。"""
        if stats is None:
            stats = self._last_stats
        streams = []
        for state in self._streams.values():
            window = self._stream_inbound_window_locked(state)
            streams.append(state.snapshot(window))
        return {
            "connected": self._connected,
            "connect_error": self._connect_error,
            "demo_started": self._demo_started,
            "max_buffered_per_stream": MAX_BUFFERED,
            "connection_inbound_window": (
                self._conn.inbound_flow_control_window
                if self._conn is not None else None
            ),
            "sender_stats": stats,
            "streams": streams,
            "logs": list(self._log),
        }
