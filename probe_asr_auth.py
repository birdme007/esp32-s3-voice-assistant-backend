# -*- coding: utf-8 -*-
"""探测当前 ASR_API_KEY 对各火山语音资源的授权情况（只读，不上传真实音频）。"""
import asyncio
import json
import os
import uuid
import urllib.error
import urllib.request

import websockets

API_KEY = os.environ.get("ASR_API_KEY", "")
HOST = "openspeech.bytedance.com"

# ---- 待探测资源：HTTP 类 ----
HTTP_PROBES = [
    ("auc 2.0 标准版(基线)", "volc.seedasr.auc",
     "https://openspeech.bytedance.com/api/v3/auc/bigmodel/submit"),
    ("auc turbo 极速版", "volc.bigasr.auc_turbo",
     "https://openspeech.bytedance.com/api/v3/auc/bigmodel/recognize/flash"),
]

# ---- 待探测资源：WebSocket 流式类 ----
WS_PROBES = [
    ("sauc 2.0 小时版", "volc.seedasr.sauc.duration",
     "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel_nostream"),
    ("sauc 2.0 并发版", "volc.seedasr.sauc.concurrent",
     "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel_nostream"),
    ("sauc 1.0 小时版", "volc.bigasr.sauc.duration",
     "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel_nostream"),
    ("sauc 1.0 并发版", "volc.bigasr.sauc.concurrent",
     "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel_nostream"),
]


def probe_http(name, resource_id, url):
    payload = {
        "user": {"uid": "pc-backend"},
        "audio": {"data": "", "format": "wav", "rate": 16000, "bits": 16, "channel": 1},
        "request": {"model_name": "bigmodel", "enable_itn": True, "enable_punc": True},
    }
    headers = {
        "Content-Type": "application/json",
        "X-Api-Key": API_KEY,
        "X-Api-Resource-Id": resource_id,
        "X-Api-Request-Id": str(uuid.uuid4()),
        "X-Api-Sequence": "-1",
    }
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                 headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            code = resp.headers.get("X-Api-Status-Code")
            msg = resp.headers.get("X-Api-Message")
            body = resp.read().decode("utf-8", "ignore")[:200]
        print(f"[HTTP] {name} ({resource_id}) -> code={code} msg={msg} body={body}")
    except urllib.error.HTTPError as e:
        code = e.headers.get("X-Api-Status-Code")
        msg = e.headers.get("X-Api-Message")
        body = e.read().decode("utf-8", "ignore")[:200]
        print(f"[HTTP] {name} ({resource_id}) -> HTTP {e.code} code={code} msg={msg} body={body}")
    except Exception as e:
        print(f"[HTTP] {name} ({resource_id}) -> 异常: {e}")


def _build_full_request():
    payload = json.dumps({
        "user": {"uid": "pc-backend"},
        "audio": {"format": "pcm", "rate": 16000, "bits": 16, "channel": 1},
        "request": {"model_name": "bigmodel", "enable_punc": True},
    }).encode("utf-8")
    header = bytes([0x11, 0x11, 0x10, 0x00])          # v1/hdrsz4, full req+seq, JSON, none
    seq = (1).to_bytes(4, "big")
    size = len(payload).to_bytes(4, "big")
    return header + seq + size + payload


async def probe_ws(name, resource_id, uri):
    headers = {
        "X-Api-Key": API_KEY,
        "X-Api-Resource-Id": resource_id,
        "X-Api-Connect-Id": str(uuid.uuid4()),
        "X-Api-Sequence": "-1",
    }
    try:
        async with websockets.connect(uri, additional_headers=headers, open_timeout=15) as ws:
            print(f"[WS] {name} ({resource_id}) -> 握手成功(101)")
            await ws.send(_build_full_request())
            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=10)
                if isinstance(msg, bytes) and len(msg) >= 2:
                    mtype = msg[1] >> 4
                    print(f"[WS] {name} 首包 type=0x{mtype:01x} head={msg[:8].hex()} body={msg[8:180]!r}")
                else:
                    print(f"[WS] {name} 首包: {str(msg)[:180]}")
            except asyncio.TimeoutError:
                print(f"[WS] {name} 握手成功但首包超时")
    except Exception as e:
        print(f"[WS] {name} ({resource_id}) -> 握手/连接失败: {type(e).__name__}: {e}")


async def main():
    if not API_KEY:
        print("未读取到 ASR_API_KEY")
        return
    for name, rid, url in HTTP_PROBES:
        probe_http(name, rid, url)
    for name, rid, uri in WS_PROBES:
        await probe_ws(name, rid, uri)


if __name__ == "__main__":
    asyncio.run(main())
