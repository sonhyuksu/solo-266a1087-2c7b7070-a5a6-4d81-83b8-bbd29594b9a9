#!/usr/bin/env python3
"""联调页面（Flask）：操作单条 h2 连接上的多路文件下载并展示流控状态。"""
from __future__ import annotations

import logging
import os

from flask import Flask, jsonify, render_template, request, send_file

from h2_client import H2ClientManager

logging.basicConfig(
    level=os.environ.get("H2DEMO_LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

app = Flask(__name__)
manager = H2ClientManager(
    host=os.environ.get("H2DEMO_SENDER_HOST", "sender"),
    port=int(os.environ.get("H2DEMO_SENDER_PORT", "8080")),
    download_dir=os.environ.get("H2DEMO_DOWNLOAD_DIR", "/tmp/h2demo-downloads"),
)


@app.get("/")
def index():
    return render_template("index.html")


@app.post("/api/start")
def start_demo():
    try:
        return jsonify(manager.start_demo())
    except OSError as exc:
        return jsonify({"error": str(exc)}), 502


@app.post("/api/resume/<int:stream_id>")
def resume(stream_id: int):
    try:
        return jsonify(manager.resume(stream_id))
    except KeyError:
        return jsonify({"error": f"流 {stream_id} 不存在"}), 404


@app.post("/api/cancel/<int:stream_id>")
def cancel(stream_id: int):
    try:
        return jsonify(manager.cancel(stream_id))
    except KeyError:
        return jsonify({"error": f"流 {stream_id} 不存在"}), 404


@app.post("/api/open")
def open_stream():
    file_name = request.json.get("file_name") if request.is_json else None
    try:
        return jsonify(manager.open_stream(file_name))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except OSError as exc:
        return jsonify({"error": str(exc)}), 502


@app.post("/api/reset")
def reset_demo():
    return jsonify(manager.reset_demo())


@app.get("/api/status")
def status():
    return jsonify(manager.status())


@app.get("/download/<int:stream_id>")
def download(stream_id: int):
    snap = next(
        (s for s in manager.status()["streams"] if s["stream_id"] == stream_id),
        None,
    )
    if snap is None or not snap.get("output_path") or snap["status"] != "completed":
        return "该流尚无已完成的本地文件", 404
    if not os.path.exists(snap["output_path"]):
        return "本地文件已被清理", 404
    return send_file(
        snap["output_path"],
        as_attachment=True,
        download_name=f"{snap['file_name']}-via-stream{stream_id}",
    )


if __name__ == "__main__":
    app.run(
        host=os.environ.get("H2DEMO_WEB_HOST", "0.0.0.0"),
        port=int(os.environ.get("H2DEMO_WEB_PORT", "5000")),
        threaded=True,
    )
