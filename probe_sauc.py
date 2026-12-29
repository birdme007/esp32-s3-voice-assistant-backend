# -*- coding: utf-8 -*-
"""离线冒烟：用现成上行 WAV 走一遍 realtime 会话，验证建连/上传/定稿/收尾。
用法: py probe_sauc.py [wav路径]
"""
import os
import sys
import time
import winreg

# 注册表兜底读凭证（必须在 import asr_sauc 之前设置环境变量）
if not os.environ.get("ASR_API_KEY"):
    try:
        k = winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment")
        v, _ = winreg.QueryValueEx(k, "ASR_API_KEY")
        os.environ["ASR_API_KEY"] = v
    except Exception:
        pass

from asr_sauc import SaucRealtime  # noqa: E402


def load_pcm(path):
    with open(path, "rb") as f:
        data = f.read()
    return data[44:]  # 去掉 44 字节 WAV 头


wav = sys.argv[1] if len(sys.argv) > 1 else r"D:\temp\httpd\uploads\voice_003.wav"
pcm = load_pcm(wav)
print(f"[probe] {wav} PCM bytes={len(pcm)} 时长={len(pcm) / 32000:.2f}s")

sess = SaucRealtime(uid="probe")
t0 = time.time()
sess.start()
print(f"[probe] 建连耗时={(time.time() - t0) * 1000:.0f}ms")

# 100ms 一块 = 16000*2*0.1 = 3200 字节，按真实时钟喂
chunk = 3200
for i in range(0, len(pcm), chunk):
    sess.append(pcm[i:i + chunk])
    time.sleep(0.1)

t1 = time.time()
text = sess.finish(timeout=8.0)
print(f"[probe] 定稿耗时={(time.time() - t1) * 1000:.0f}ms  text={text!r}")
sess.close()
print("[probe] done")
