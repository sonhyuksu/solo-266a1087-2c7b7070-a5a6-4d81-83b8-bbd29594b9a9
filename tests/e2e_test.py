#!/usr/bin/env python3
"""端到端联调测试（不依赖 docker，直接在本机起两个进程/线程）。

覆盖需求点：
1. 两份 > 64 KiB 文件，同一条 h2 连接、两路并发流；
2. 一路暂停启动，未消费缓冲严格 <= 64 KiB，流窗口耗尽；
3. 停读流卡住期间，另一路在同一连接上完整下载且 SHA-256 一致；
4. 继续后沿原流收齐、校验一致；
5. 取消一路（RST_STREAM）后缓冲/句柄释放，同一连接仍可开新流下载；
6. 发送端攒批：新连接只下载 file-a 时，含制品 DATA 的套接字写入次数
   不超过制品 DATA 帧数的一半，且每条连接已读未发峰值 <= 64 KiB；
7. 联调页可查看当前连接的制品 DATA 帧数与含制品 DATA 的套接字写入次数；
8. Flask 页面与 API 可正常工作。
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "receiver"))
sys.path.insert(0, os.path.join(ROOT, "sender"))

from h2_client import H2ClientManager, MAX_BUFFERED  # noqa: E402

PORT = int(os.environ.get("TEST_SENDER_PORT", "18080"))
DATA_DIR = os.path.join(ROOT, "tests", "_data")
DOWNLOAD_DIR = os.path.join(ROOT, "tests", "_downloads")

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✔ {name}")
    else:
        FAIL += 1
        print(f"  ✘ {name} {detail}")


def wait_for(predicate, timeout: float = 10.0, interval: float = 0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def stream(st, sid: int) -> dict:
    return next(s for s in st["streams"] if s["stream_id"] == sid)


def main() -> int:
    # 清理旧产物
    subprocess.run(
        [sys.executable, os.path.join(ROOT, "sender", "generate_files.py")],
        check=True, env={**os.environ, "H2DEMO_DATA_DIR": DATA_DIR},
    )
    with open(os.path.join(DATA_DIR, "manifest.json"), encoding="utf-8") as fh:
        manifest = json.load(fh)["files"]
    for spec in manifest.values():
        check(f"{os.path.basename(spec['path'])} 大于 64 KiB",
              spec["size"] > 64 * 1024, f"size={spec['size']}")

    sender = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "sender", "h2_server.py")],
        env={**os.environ,
             "H2DEMO_DATA_DIR": DATA_DIR,
             "H2DEMO_SENDER_HOST": "127.0.0.1",
             "H2DEMO_SENDER_PORT": str(PORT)},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    try:
        if not wait_for(lambda: sender.poll() is None and _port_open(PORT)):
            print(sender.stdout.read() if sender.stdout else "no logs")
            return 1

        mgr = H2ClientManager("127.0.0.1", PORT, DOWNLOAD_DIR)

        print("\n[1] 启动演示：流1自动消费 / 流3暂停启动，同一连接")
        st = mgr.start_demo()
        check("仅一条 h2 连接", st["connected"] is True)
        s1, s3 = stream(st, 1), stream(st, 3)
        check("流1 自动消费", s1["paused"] is False)
        check("流3 暂停启动", s3["paused"] is True)

        print("\n[2] 等流3（暂停流）窗口耗尽并稳定")
        # receiver_window_remaining 是接收方真实的流级接收窗口余量
        ok = wait_for(lambda: stream(mgr.status(), 3)["receiver_window_remaining"] == 0)
        check("暂停流的流接收窗口耗尽为 0", ok)
        time.sleep(0.5)  # 再等一拍，确认发送端不会越窗口多发
        s3 = stream(mgr.status(), 3)
        check("未消费缓冲 <= 64 KiB 上限",
              s3["buffered"] <= MAX_BUFFERED, f"buffered={s3['buffered']}")
        check("未消费缓冲已撑满到 64 KiB",
              s3["buffered"] == MAX_BUFFERED, f"buffered={s3['buffered']}")
        check("暂停流已消费字节为 0", s3["consumed"] == 0)

        print("\n[3] 流3停读期间，流1 沿同一连接下载完整份文件")
        ok = wait_for(lambda: stream(mgr.status(), 1)["status"] == "completed")
        check("流1 在同连接上完成", ok)
        s1 = stream(mgr.status(), 1)
        check("流1 字节数与文件一致",
              s1["consumed"] == manifest["file-a"]["size"])
        check("流1 SHA-256 校验一致", s1["sha256_match"] is True)
        check("流1 无遗留缓冲", s1["buffered"] == 0)
        with open(s1["output_path"], "rb") as fh:
            disk_hash = hashlib.sha256(fh.read()).hexdigest()
        check("流1 落盘文件哈希与清单一致",
              disk_hash == manifest["file-a"]["sha256"])
        s3 = stream(mgr.status(), 3)
        check("此时流3 仍处于暂停且窗口为 0",
              s3["paused"] and s3["receiver_window_remaining"] == 0)

        print("\n[4] 继续流3：沿原流收齐 file-b 并校验")
        mid = mgr.resume(3)
        mid3 = stream(mid, 3)
        check("继续后缓冲被立即消费、窗口开始恢复",
              mid3["buffered"] == 0 and mid3["receiver_window_remaining"] > 0,
              f"buf={mid3['buffered']} win={mid3['receiver_window_remaining']}")
        ok = wait_for(lambda: stream(mgr.status(), 3)["status"] == "completed")
        check("流3 继续后在原流上完成", ok)
        s3 = stream(mgr.status(), 3)
        check("流3 字节数与 file-b 一致",
              s3["consumed"] == manifest["file-b"]["size"],
              f"consumed={s3['consumed']}")
        check("流3 SHA-256 校验一致", s3["sha256_match"] is True)
        check("流3 缓冲已清空", s3["buffered"] == 0)
        with open(s3["output_path"], "rb") as fh:
            disk_hash = hashlib.sha256(fh.read()).hexdigest()
        check("流3 落盘文件哈希与清单一致",
              disk_hash == manifest["file-b"]["sha256"])

        print("\n[5] 取消场景：新连接上暂停再取消，连接仍可下载")
        mgr.reset_demo()
        mgr.start_demo()
        wait_for(lambda: stream(mgr.status(), 3)["receiver_window_remaining"] == 0)
        st = mgr.cancel(3)
        s3 = stream(st, 3)
        check("被取消流状态为 canceled", s3["status"] == "canceled")
        check("被取消流缓冲已释放", s3["buffered"] == 0)
        # 同一连接上再开一路
        new_snap = mgr.open_stream("file-b")
        new_id = new_snap["stream_id"]
        ok = wait_for(lambda: stream(mgr.status(), new_id)["status"] == "completed")
        check("取消后同连接新流仍可完整下载", ok)
        ns = stream(mgr.status(), new_id)
        check("新流 SHA-256 校验一致", ns["sha256_match"] is True)
        check("新流字节数正确",
              ns["consumed"] == manifest["file-b"]["size"])
        check("连接始终是同一条（connected=True）", mgr.status()["connected"])

        print("\n[6] 攒批与统计：新连接只下载 file-a，写入次数 ≤ 帧数的一半")
        mgr.reset_demo()
        snap = mgr.open_stream("file-a")
        only_id = snap["stream_id"]
        ok = wait_for(lambda: stream(mgr.status(), only_id)["status"] == "completed")
        check("新连接单独下载 file-a 完成", ok)
        only = stream(mgr.status(), only_id)
        check("file-a SHA-256 校验一致", only["sha256_match"] is True)
        stats = mgr.fetch_stats()
        check("能取到当前连接的发送端统计", stats is not None)
        if stats:
            check("制品 DATA 帧数 ≥ 2",
                  stats["data_frames"] >= 2, f"frames={stats['data_frames']}")
            check("含制品 DATA 的写入次数 ≤ 帧数的一半",
                  0 < stats["data_writes"] * 2 <= stats["data_frames"],
                  f"writes={stats['data_writes']} frames={stats['data_frames']}")
            check("已读未发峰值 ≤ 64 KiB",
                  stats["read_unsent_peak"] <= 64 * 1024,
                  f"peak={stats['read_unsent_peak']}")
            check("统计上限字段为 64 KiB", stats["max_unsent"] == 64 * 1024)

        print("\n[7] Flask 页面与 API 冒烟测试")
        os.environ.setdefault("H2DEMO_SENDER_HOST", "127.0.0.1")
        os.environ["H2DEMO_SENDER_PORT"] = str(PORT)
        os.environ["H2DEMO_DOWNLOAD_DIR"] = DOWNLOAD_DIR
        import importlib
        import app as flask_app
        importlib.reload(flask_app)
        client = flask_app.app.test_client()
        r = client.get("/")
        check("GET / 返回 200", r.status_code == 200)
        r = client.get("/api/status")
        check("GET /api/status 返回 200", r.status_code == 200)
        body = r.get_json()
        check("status 中含 streams 列表", isinstance(body.get("streams"), list))
        r = client.post("/api/reset")
        check("POST /api/reset 返回 200", r.status_code == 200)
        r = client.post("/api/start")
        check("POST /api/start 返回 200", r.status_code == 200)
        r = client.get("/download/999")
        check("下载不存在的流返回 404", r.status_code == 404)
        # 下载走 Flask 进程内自己的 manager 实例
        web_mgr = flask_app.manager
        ok = wait_for(lambda: stream(web_mgr.status(), 1)["status"] == "completed")
        check("Flask manager 的流1 完成", ok)
        r = client.get("/download/1")
        check("下载已完成流返回 200", r.status_code == 200)
        check("下载内容哈希正确",
              hashlib.sha256(r.data).hexdigest()
              == manifest["file-a"]["sha256"])

        print("\n[8] Flask 侧统计：复位后只下载 file-a，页面可见帧数/写入次数")
        r = client.post("/api/reset")
        check("POST /api/reset 返回 200", r.status_code == 200)
        r = client.post("/api/open", json={"file_name": "file-a"})
        check("POST /api/open 返回 200", r.status_code == 200)
        web_id = r.get_json()["stream_id"]
        ok = wait_for(lambda: stream(web_mgr.status(), web_id)["status"] == "completed")
        check("Flask 侧 file-a 下载完成", ok)
        r = client.get("/api/status")
        body = r.get_json()
        ss = body.get("sender_stats")
        check("status 含当前连接发送端统计", isinstance(ss, dict))
        if ss:
            check("统计含制品 DATA 帧数与写入次数字段",
                  "data_frames" in ss and "data_writes" in ss)
            check("Flask 侧写入次数 ≤ 帧数的一半",
                  0 < ss["data_writes"] * 2 <= ss["data_frames"],
                  f"writes={ss['data_writes']} frames={ss['data_frames']}")

    finally:
        sender.terminate()
        try:
            sender.wait(timeout=5)
        except subprocess.TimeoutExpired:
            sender.kill()

    print(f"\n结果：{PASS} 通过, {FAIL} 失败")
    return 1 if FAIL else 0


def _port_open(port: int) -> bool:
    import socket
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


if __name__ == "__main__":
    sys.exit(main())
