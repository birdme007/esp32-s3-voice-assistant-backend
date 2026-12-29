# -*- coding: utf-8 -*-
"""探针：验证 edge-tts stream() -> ffmpeg pipe -> s16le PCM 流式管线，
测量首批 PCM 到达时延与总时长，不影响主后端。"""
import asyncio
import subprocess
import threading
import time

import edge_tts
import imageio_ffmpeg

VOICE = "zh-CN-XiaoxiaoNeural"
RATE = "-10%"
SR = 16000


async def _feed(comm, proc):
    async for chunk in comm.stream():
        if chunk["type"] == "audio":
            proc.stdin.write(chunk["data"])
    proc.stdin.close()


def probe(text):
    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
    proc = subprocess.Popen(
        [ffmpeg, "-hide_banner", "-loglevel", "error", "-i", "pipe:0",
         "-ar", str(SR), "-ac", "1", "-sample_fmt", "s16", "-f", "s16le", "pipe:1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    comm = edge_tts.Communicate(text, voice=VOICE, rate=RATE,
                                connect_timeout=5, receive_timeout=6,
                                max_retries=1, retry_delay=0.5)

    t0 = time.time()
    first_pcm_at = None
    pcm = bytearray()

    def writer():
        asyncio.run(_feed(comm, proc))

    threading.Thread(target=writer, daemon=True).start()

    while True:
        buf = proc.stdout.read(2048)
        if not buf:
            break
        if first_pcm_at is None:
            first_pcm_at = time.time()
        pcm.extend(buf)
    proc.wait()

    n = len(pcm) // 2
    dur = n / SR
    first_ms = (first_pcm_at - t0) * 1000 if first_pcm_at else -1
    print(f"text={text!r}")
    print(f"  首批PCM={first_ms:.0f}ms  样本数={n}  时长={dur:.2f}s  PCM字节={len(pcm)}")
    print()


if __name__ == "__main__":
    probe("现在是下午9点35分")
    probe("今天是3月22日，星期六。")
    probe("当然可以啊，想聊点什么呢？")
