#!/usr/bin/env python3
"""生成联调用的两份内置文件（均大于 64 KiB）并写出 SHA-256 清单。

数据由哈希链派生，确定性、不可压缩，避免全零数据在演示时造成误导。
"""
from __future__ import annotations

import hashlib
import json
import os

# 两份文件都严格大于 64 KiB(65536 字节)
FILE_SPECS = [
    ("file-a", 120_000),
    ("file-b", 200_000),
]


def render(seed: bytes, size: int) -> bytes:
    """以哈希链生成 size 字节的确定性二进制内容。"""
    out = bytearray()
    block = seed
    while len(out) < size:
        block = hashlib.sha256(block).digest()
        out.extend(block)
    return bytes(out[:size])


def main() -> None:
    base = os.environ.get("H2DEMO_DATA_DIR", os.path.dirname(os.path.abspath(__file__)))
    os.makedirs(base, exist_ok=True)
    manifest = {"files": {}}
    for name, size in FILE_SPECS:
        payload = render(seed=name.encode("utf-8"), size=size)
        path = os.path.join(base, name)
        with open(path, "wb") as fh:
            fh.write(payload)
        digest = hashlib.sha256(payload).hexdigest()
        manifest["files"][name] = {
            "path": path,
            "size": size,
            "sha256": digest,
        }
        print(f"generated {name}: {size} bytes sha256={digest}")
    with open(os.path.join(base, "manifest.json"), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
