# -*- coding: utf-8 -*-
r"""
ASR 单测：不经过板子/MQTT，直接对本地 wav 调火山一句话识别。
用法：
  1. 先在 asr_volc.py 填好 ASR_APPID / ASR_TOKEN / ASR_CLUSTER
  2. py D:\temp\httpd\asr_test.py [wav路径]
默认识别 uploads\voice_000.wav
"""
import os
import sys

from asr_volc import recognize, configured

DEFAULT_WAV = r"D:\temp\httpd\uploads\voice_000.wav"


def main():
    wav = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_WAV
    if not configured():
        print("[ASR] 未配置凭证：先在 asr_volc.py 填 ASR_APPID/ASR_TOKEN/ASR_CLUSTER")
        return
    if not os.path.exists(wav):
        print(f"[ASR] 文件不存在: {wav}")
        return
    print(f"[ASR] 识别中: {wav}", flush=True)
    text = recognize(wav, uid="asr-test")
    print(f"[ASR] 识别结果: {text!r}")


if __name__ == "__main__":
    main()
