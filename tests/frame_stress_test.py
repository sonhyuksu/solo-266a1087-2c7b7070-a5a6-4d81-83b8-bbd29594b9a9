#!/usr/bin/env python3
"""帧级与压力验证：
- 用一个极简 h2 帧解析器在 TCP 层抓包，确认所有 HEADERS/DATA/RST_STREAM
  都承载在同一条 TCP 连接上，且能观察到 WINDOW_UPDATE 的流控交互；
- 新连接只下载 file-a：核对发送端统计中「含制品 DATA 的套接字写入次数」
  不超过「制品 DATA 帧数」的一半，且已读未发峰值不超过 64 KiB；
- 并发 4 路流、随机取消其中 2 路，验证连接始终存活、其余流完整收齐。
"""
from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "receiver"))
sys.path.insert(0, os.path.join(ROOT, "sender"))

from h2.config import H2Configuration  # noqa: E402
from h2.connection import H2Connection  # noqa: E402
from h2.events import (  # noqa: E402
    DataReceived,
    StreamEnded,
    StreamReset,
)
from h2.settings import SettingCodes  # noqa: E402

PORT = 18097
DATA_DIR = os.path.join(ROOT, "tests", "_data2")

FRAME_TYPES = {
    0x0: "DATA", 0x1: "HEADERS", 0x3: "RST_STREAM",
    0x4: "SETTINGS", 0x7: "GOAWAY", 0x8: "WINDOW_UPDATE",
}


def parse_frames(buf: bytes):
    """极简 h2 帧切分（不解析 HPACK，只看帧头 9 字节）。"""
    out = []
    i = 0
    while len(buf) - i >= 9:
        length = int.from_bytes(buf[i:i + 3], "big")
        ftype = buf[i + 3]
        flags = buf[i + 4]
        sid = int.from_bytes(buf[i + 5:i + 9], "big") & 0x7FFFFFFF
        if len(buf) - i < 9 + length:
            break
        out.append((ftype, FRAME_TYPES.get(ftype, f"T{ftype}"), sid,
                    flags, length))
        i += 9 + length
    return out, buf[i:]


def raw_capture_demo() -> None:
    print("[A] 帧级抓包：两路请求是否复用同一 TCP 连接")
    sock = socket.create_connection(("127.0.0.1", PORT))
    conn = H2Connection(config=H2Configuration(client_side=True,
                                               header_encoding="utf-8"))
    conn.initiate_connection()
    conn.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 65536})
    conn.increment_flow_control_window(1024 * 1024 - 65535, None)
    sock.sendall(conn.data_to_send())

    for sid, name in ((1, "file-a"), (3, "file-b")):
        conn.send_headers(sid, [
            (":method", "GET"), (":path", f"/files/{name}"),
            (":scheme", "http"), (":authority", "s"),
        ], end_stream=True)
    sock.sendall(conn.data_to_send())

    seen: dict[str, set[int]] = {}
    captured = b""
    deadlines = {"done": 0}
    sock.settimeout(5)
    try:
        while deadlines["done"] < 2:
            chunk = sock.recv(65535)
            if not chunk:
                break
            captured += chunk
            frames, captured = parse_frames(captured)
            for _ftype, name, sid, flags, length in frames:
                seen.setdefault(name, set()).add(sid)
                if name == "DATA" and flags & 0x1:
                    deadlines["done"] += 1
            events = conn.receive_data(chunk)
            for ev in events:
                if isinstance(ev, DataReceived):
                    conn.acknowledge_received_data(ev.flow_controlled_length,
                                                   ev.stream_id)
            sock.sendall(conn.data_to_send())
    except socket.timeout:
        pass
    finally:
        sock.close()

    data_streams = seen.get("DATA", set())
    header_streams = seen.get("HEADERS", set())
    print(f"    HEADERS 帧出现的流: {sorted(header_streams)}")
    print(f"    DATA 帧出现的流:    {sorted(data_streams)}")
    print(f"    WINDOW_UPDATE 帧:   {sorted(seen.get('WINDOW_UPDATE', set()))}")
    assert {1, 3} <= header_streams, "两路响应头缺失"
    assert {1, 3} <= data_streams, "两路 DATA 缺失"
    print("    ✔ 两路流的全部帧均来自同一条 TCP 连接（本脚本只持有 1 个 socket）")


def window_update_demo() -> None:
    """小连接窗口起步，确认消费后能观察到连接级（流 0）WINDOW_UPDATE。"""
    print("\n[A2] 连接级 WINDOW_UPDATE 触发验证（初始连接窗口保持 65535）")
    sock = socket.create_connection(("127.0.0.1", PORT))
    conn = H2Connection(config=H2Configuration(client_side=True,
                                               header_encoding="utf-8"))
    conn.initiate_connection()  # 不扩连接窗口，保持默认 65535
    conn.send_headers(1, [
        (":method", "GET"), (":path", "/files/file-a"),
        (":scheme", "http"), (":authority", "s"),
    ], end_stream=True)
    sock.sendall(conn.data_to_send())

    seen: set[int] = set()
    captured_in = b""
    captured_out = b""
    done = False
    sock.settimeout(5)
    try:
        while not done:
            chunk = sock.recv(65535)
            if not chunk:
                break
            captured_in += chunk
            frames, captured_in = parse_frames(captured_in)
            events = conn.receive_data(chunk)
            for ev in events:
                if isinstance(ev, DataReceived):
                    conn.acknowledge_received_data(ev.flow_controlled_length,
                                                   ev.stream_id)
            if any(isinstance(e, StreamEnded) for e in events):
                done = True
            # WINDOW_UPDATE 是本端「发出」的帧，检查出站字节
            out = conn.data_to_send()
            captured_out += out
            out_frames, captured_out = parse_frames(captured_out)
            for _ftype, name, sid, _flags, _length in out_frames:
                if name == "WINDOW_UPDATE":
                    seen.add(sid)
            sock.sendall(out)
    finally:
        sock.close()
    print(f"    观察到 WINDOW_UPDATE 的流 ID 集合: {sorted(seen)}（0=连接级）")
    assert 0 in seen, "未观察到连接级 WINDOW_UPDATE"
    print("    ✔ 接收端消费数据后正确归还连接级/流级窗口")


def batching_demo(manifest: dict) -> None:
    """新连接只下载 file-a：核对制品 DATA 帧数与含制品 DATA 的写入次数。"""
    print("\n[C] 攒批验证：新连接只下载 file-a，读取发送端统计")
    sock = socket.create_connection(("127.0.0.1", PORT))
    conn = H2Connection(config=H2Configuration(client_side=True,
                                               header_encoding="utf-8"))
    conn.initiate_connection()
    conn.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 65536})
    conn.increment_flow_control_window(1024 * 1024 - 65535, None)
    conn.send_headers(1, [
        (":method", "GET"), (":path", "/files/file-a"),
        (":scheme", "http"), (":authority", "s"),
    ], end_stream=True)
    sock.sendall(conn.data_to_send())

    hasher = hashlib.sha256()
    got = 0
    stats: dict | None = None
    stats_buf = bytearray()
    file_done = stats_done = False
    sock.settimeout(5)
    try:
        while not (file_done and stats_done):
            chunk = sock.recv(65535)
            if not chunk:
                break
            events = conn.receive_data(chunk)
            for ev in events:
                if isinstance(ev, DataReceived):
                    conn.acknowledge_received_data(ev.flow_controlled_length,
                                                   ev.stream_id)
                    if ev.stream_id == 1:
                        hasher.update(ev.data)
                        got += len(ev.data)
                    elif ev.stream_id == 3:
                        stats_buf.extend(ev.data)
                elif isinstance(ev, StreamEnded):
                    if ev.stream_id == 1:
                        file_done = True
                        # 文件收齐后在同一连接上查询发送端统计
                        conn.send_headers(3, [
                            (":method", "GET"), (":path", "/__stats"),
                            (":scheme", "http"), (":authority", "s"),
                        ], end_stream=True)
                    elif ev.stream_id == 3:
                        stats = json.loads(bytes(stats_buf).decode("utf-8"))
                        stats_done = True
            sock.sendall(conn.data_to_send())
    finally:
        sock.close()

    spec = manifest["files"]["file-a"]
    assert got == spec["size"], f"file-a 字节数不符: {got}"
    assert hasher.hexdigest() == spec["sha256"], "file-a SHA-256 不一致"
    print(f"    file-a 收齐 {got} 字节，SHA-256 一致 ✔")
    assert stats is not None, "未取到 /__stats 响应"
    frames, writes = stats["data_frames"], stats["data_writes"]
    print(f"    制品 DATA 帧数={frames}，含制品 DATA 的套接字写入次数={writes}，"
          f"已读未发峰值={stats['read_unsent_peak']}/{stats['max_unsent']}")
    assert frames >= 2, "帧数异常"
    assert 0 < writes * 2 <= frames, \
        f"写入次数应不超过帧数的一半: writes={writes} frames={frames}"
    assert stats["read_unsent_peak"] <= 65536, "已读未发峰值超过 64 KiB"
    print("    ✔ 写入次数 ≤ 帧数的一半，已读未发峰值 ≤ 64 KiB")


def stress_demo(manifest: dict) -> None:
    print("\n[B] 压力验证：单连接 4 路并发，取消 2 路，其余 2 路完整收齐")
    sock = socket.create_connection(("127.0.0.1", PORT))
    conn = H2Connection(config=H2Configuration(client_side=True,
                                               header_encoding="utf-8"))
    conn.initiate_connection()
    conn.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 65536})
    conn.increment_flow_control_window(1024 * 1024 - 65535, None)
    sock.sendall(conn.data_to_send())

    plan = [(1, "file-a", False), (3, "file-b", True),
            (5, "file-b", False), (7, "file-a", True)]
    states: dict[int, dict] = {}
    for sid, name, will_cancel in plan:
        conn.send_headers(sid, [
            (":method", "GET"), (":path", f"/files/{name}"),
            (":scheme", "http"), (":authority", "s"),
        ], end_stream=True)
        states[sid] = {"name": name, "cancel": will_cancel,
                       "hash": hashlib.sha256(), "got": 0,
                       "status": "open"}
    sock.sendall(conn.data_to_send())

    # 流 3、7 在收到首个 DATA 后立即 RST_STREAM
    rst_sent: set[int] = set()
    stats: dict | None = None
    stats_buf = bytearray()
    stats_requested = False
    sock.settimeout(8)
    while any(s["status"] == "open" for s in states.values()) or stats is None:
        chunk = sock.recv(65535)
        if not chunk:
            break
        events = conn.receive_data(chunk)
        for ev in events:
            sid = getattr(ev, "stream_id", None)
            if sid == 9:
                if isinstance(ev, DataReceived):
                    stats_buf.extend(ev.data)
                    conn.acknowledge_received_data(ev.flow_controlled_length, sid)
                elif isinstance(ev, StreamEnded):
                    stats = json.loads(bytes(stats_buf).decode("utf-8"))
                continue
            if sid not in states:
                continue
            st = states[sid]
            if isinstance(ev, DataReceived):
                if st["cancel"] and sid not in rst_sent:
                    conn.reset_stream(sid)
                    rst_sent.add(sid)
                    st["status"] = "canceled"
                    continue
                if st["status"] != "open":
                    continue
                st["hash"].update(ev.data)
                st["got"] += len(ev.data)
                conn.acknowledge_received_data(ev.flow_controlled_length, sid)
            elif isinstance(ev, StreamEnded):
                st["status"] = "completed"
            elif isinstance(ev, StreamReset):
                if st["status"] == "open":
                    st["status"] = "reset-by-peer"
        if not stats_requested and all(s["status"] != "open"
                                       for s in states.values()):
            # 全部流收尾后在同一连接上查询发送端统计
            conn.send_headers(9, [
                (":method", "GET"), (":path", "/__stats"),
                (":scheme", "http"), (":authority", "s"),
            ], end_stream=True)
            stats_requested = True
        sock.sendall(conn.data_to_send())
    sock.close()

    for sid, st in sorted(states.items()):
        if st["cancel"]:
            ok = st["status"] == "canceled"
            print(f"    流 {sid}: 预期取消，实际={st['status']} {'✔' if ok else '✘'}")
            assert ok
        else:
            spec = manifest["files"][st["name"]]
            size_ok = st["got"] == spec["size"]
            hash_ok = st["hash"].hexdigest() == spec["sha256"]
            print(f"    流 {sid}: 收齐 {st['got']}/{spec['size']} 字节，"
                  f"哈希{'一致' if hash_ok else '不一致'} "
                  f"{'✔' if size_ok and hash_ok else '✘'}")
            assert size_ok and hash_ok
    print("    ✔ 取消 2 路后同一连接上的另外 2 路全部完整、SHA-256 一致")
    assert stats is not None, "压力场景下未取到 /__stats 响应"
    frames, writes = stats["data_frames"], stats["data_writes"]
    print(f"    本连接制品 DATA 帧数={frames}，含制品 DATA 的写入次数={writes}，"
          f"已读未发峰值={stats['read_unsent_peak']}/{stats['max_unsent']}")
    assert 0 < writes <= frames, "写入次数不应超过帧数"
    assert stats["read_unsent_peak"] <= 65536, "已读未发峰值超过 64 KiB"
    print("    ✔ 取消场景下统计合理，已读未发峰值 ≤ 64 KiB")


def main() -> int:
    subprocess.run(
        [sys.executable, os.path.join(ROOT, "sender", "generate_files.py")],
        check=True, env={**os.environ, "H2DEMO_DATA_DIR": DATA_DIR})
    sender = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "sender", "h2_server.py")],
        env={**os.environ, "H2DEMO_DATA_DIR": DATA_DIR,
             "H2DEMO_SENDER_HOST": "127.0.0.1",
             "H2DEMO_SENDER_PORT": str(PORT)},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", PORT), timeout=.3).close()
                break
            except OSError:
                time.sleep(0.1)
        with open(os.path.join(DATA_DIR, "manifest.json"), encoding="utf-8") as fh:
            manifest = json.load(fh)
        raw_capture_demo()
        window_update_demo()
        batching_demo(manifest)
        stress_demo(manifest)
        print("\n全部帧级/压力断言通过")
        return 0
    finally:
        sender.terminate()
        sender.wait(timeout=5)


if __name__ == "__main__":
    sys.exit(main())
