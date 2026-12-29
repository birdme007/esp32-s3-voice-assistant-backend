# -*- coding: utf-8 -*-
"""分段计时：定位 edge 首段 / ffmpeg 管道解码 / 整段完成 各占多少。"""
import asyncio
import subprocess
import tempfile
import threading
import time
import os

import edge_tts
import imageio_ffmpeg

VOICE = "zh-CN-XiaoxiaoNeural"
RATE = "-10%"

SHORT = "现在是下午9点45分"
LONG = ("从前有只小刺猬，它每天把捡到的果子扎在背上带回家，有一天发现背上的果子全被"
        "小鸟啄了个洞，它气呼呼地追了一路，最后小鸟叼来一颗最甜的果子放在它鼻尖上，"
        "小刺猬就笑了。")


async def edge_stream_timing(text):
    t0 = time.time()
    first_audio = None
    chunks = 0
    mp3 = 0
    async for ch in edge_tts.Communicate(
            text, voice=VOICE, rate=RATE, connect_timeout=5,
            receive_timeout=6, max_retries=1, retry_delay=0.5).stream():
        if ch["type"] == "audio":
            if first_audio is None:
                first_audio = time.time()
            chunks += 1
            mp3 += len(ch["data"])
    return t0, first_audio, time.time(), chunks, mp3


def ffmpeg_pcm_timing(text):
    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
    proc = subprocess.Popen(
        [ffmpeg, "-hide_banner", "-loglevel", "error", "-i", "pipe:0",
         "-ar", "16000", "-ac", "1", "-sample_fmt", "s16", "-f", "s16le", "pipe:1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    async def _feed():
        async for ch in edge_tts.Communicate(
                text, voice=VOICE, rate=RATE, connect_timeout=5,
                receive_timeout=6, max_retries=1, retry_delay=0.5).stream():
            if ch["type"] == "audio":
                proc.stdin.write(ch["data"])
        proc.stdin.close()

    t0 = time.time()
    first_pcm = None
    pcm = 0
    threading.Thread(target=lambda: asyncio.run(_feed()), daemon=True).start()
    while True:
        buf = proc.stdout.read(2048)
        if not buf:
            break
        if first_pcm is None:
            first_pcm = time.time()
        pcm += len(buf)
    proc.wait()
    return t0, first_pcm, time.time(), pcm


def save_timing(text):
    tmp = tempfile.mkdtemp()
    mp3 = os.path.join(tmp, "x.mp3")
    t0 = time.time()
    async def _g():
        await edge_tts.Communicate(
            text, voice=VOICE, rate=RATE, connect_timeout=5,
            receive_timeout=6, max_retries=1, retry_delay=0.5).save(mp3)
    asyncio.run(_g())
    t1 = time.time()
    return t0, t1, os.path.getsize(mp3)


def ms(a, b):
    return f"{(b-a)*1000:.0f}ms"


for label, text in [("SHORT", SHORT), ("LONG", LONG)]:
    t0, fa, te, n, mp3 = asyncio.run(edge_stream_timing(text))
    print(f"[{label}] edge stream: 首音频块={ms(t0,fa) if fa else 'NA'}  "
          f"整段收完={ms(t0,te)}  chunks={n} mp3={mp3}B")

    t0, fp, te, pcm = ffmpeg_pcm_timing(text)
    print(f"[{label}] ffmpeg pipe: 首批PCM={ms(t0,fp) if fp else 'NA'}  "
          f"解码完成={ms(t0,te)}  pcm={pcm}B")

    t0, t1, sz = save_timing(text)
    print(f"[{label}] save(整段mp3)={ms(t0,t1)}  mp3={sz}B")
    print()
