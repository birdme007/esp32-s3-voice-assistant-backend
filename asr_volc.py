# -*- coding: utf-8 -*-
r"""
火山引擎大模型录音文件识别（标准版 AUC，HTTP submit/query 轮询）。
含内部轮询打点。

实测可用链路（2026-12-27）：
  - 资源 ID：volc.seedasr.auc（flash turbo 未授权，未使用）
  - 音频：audio.data 传 base64（文档未列，但标准版实测接受）
  - submit：POST /api/v3/auc/bigmodel/submit，带 X-Api-Sequence: -1
  - query：POST /api/v3/auc/bigmodel/query，body {}，同一个 X-Api-Request-Id
  - 成功：header X-Api-Status-Code=20000000，body.result.text 为文本
  - 处理中：20000001 / 20000002，继续轮询
"""
import base64
import json
import os
import time
import uuid
import urllib.error
import urllib.request

# ============ 凭证（从环境变量读取，不在代码里硬编码）============
ASR_API_KEY = os.environ.get("ASR_API_KEY", "")
ASR_RESOURCE_ID = "volc.seedasr.auc"
SUBMIT_URL = "https://openspeech.bytedance.com/api/v3/auc/bigmodel/submit"
QUERY_URL = "https://openspeech.bytedance.com/api/v3/auc/bigmodel/query"
POLL_INTERVAL = 0.5   # 秒（submit 后先立即查一次，未完成再按此间隔轮询）
POLL_MAX = 20
# ============================================================


def configured() -> bool:
    return bool(ASR_API_KEY)


# ---------- 打点辅助 ----------
def _now():
    return time.time()


def _ts(ts):
    return f"{time.strftime('%H:%M:%S', time.localtime(ts))}.{int((ts % 1) * 1000):03d}"


def log(msg):
    print(f"[{_ts(_now())}] {msg}", flush=True)


def ms(a, b):
    return f"{(b - a) * 1000:.0f}ms"


def _post(url: str, payload: dict, req_id: str, with_sequence: bool):
    headers = {
        "Content-Type": "application/json",
        "X-Api-Key": ASR_API_KEY,
        "X-Api-Resource-Id": ASR_RESOURCE_ID,
        "X-Api-Request-Id": req_id,
    }
    if with_sequence:
        headers["X-Api-Sequence"] = "-1"
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            code = resp.headers.get("X-Api-Status-Code")
            msg = resp.headers.get("X-Api-Message")
            body = resp.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        code = e.headers.get("X-Api-Status-Code")
        msg = e.headers.get("X-Api-Message")
        body = e.read().decode("utf-8", "ignore")
    body_obj = json.loads(body) if body.strip() else {}
    return code, msg, body_obj


def recognize(wav_path: str, uid: str = "pc-backend"):
    """返回识别文本；未配置凭证返回 None。"""
    if not configured():
        return None
    t0 = _now()
    with open(wav_path, "rb") as f:
        b64 = base64.b64encode(f.read()).decode("utf-8")

    req_id = str(uuid.uuid4())
    payload = {
        "user": {"uid": uid},
        "audio": {"data": b64, "format": "wav", "codec": "raw",
                  "rate": 16000, "bits": 16, "channel": 1},
        "request": {"model_name": "bigmodel", "enable_itn": True, "enable_punc": True},
    }

    t_s0 = _now()
    code, msg, _ = _post(SUBMIT_URL, payload, req_id, with_sequence=True)
    t_s1 = _now()
    if code != "20000000":
        raise RuntimeError(f"ASR submit code={code} msg={msg}")
    log(f"[ASR] submit ok 耗时={ms(t_s0, t_s1)}")

    for i in range(POLL_MAX):
        t_q0 = _now()
        code, msg, body = _post(QUERY_URL, {}, req_id, with_sequence=False)
        t_q1 = _now()
        log(f"[ASR] query #{i + 1} code={code} 单次耗时={ms(t_q0, t_q1)}")
        if code == "20000000":
            result = body.get("result") or {}
            text = result.get("text", "")
            log(f"[ASR] 识别完成 总耗时={ms(t0, t_q1)} text={text}")
            return text
        if code not in ("20000001", "20000002"):
            raise RuntimeError(f"ASR query code={code} msg={msg}")
        if i < POLL_MAX - 1:
            time.sleep(POLL_INTERVAL)
    raise RuntimeError("ASR 轮询超时")
