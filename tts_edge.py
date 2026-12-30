# -*- coding: utf-8 -*-
"""
edge-tts 语音合成模块（在线神经语音）。
synthesize(text) -> 16k/单声道/s16 PCM 样本列表；失败返回 None。
依赖：edge-tts、imageio-ffmpeg（自带 ffmpeg 二进制）。
"""
import asyncio
import os
import subprocess
import tempfile
import threading
import time
import wave
import struct

import imageio_ffmpeg
import edge_tts


def _now():
    return time.time()


def _ts(ts):
    return f"{time.strftime('%H:%M:%S', time.localtime(ts))}.{int((ts % 1) * 1000):03d}"


def log(msg):
    print(f"[{_ts(_now())}] {msg}", flush=True)

VOICE = "zh-CN-XiaoxiaoNeural"
RATE = "-10%"
SAMPLE_RATE = 16000


def synthesize(text, voice=VOICE, rate=RATE, retries=2):
    """把文本合成成 PCM 样本列表。文本为空或重试后仍失败返回 None。"""
    if not text or not text.strip():
        return None

    def _ms(a, b):
        return f"{(b - a) * 1000:.0f}ms"

    last_err = None
    for attempt in range(retries + 1):
        tmp = tempfile.mkdtemp(prefix="tts_")
        mp3 = os.path.join(tmp, "tts.mp3")
        wav = os.path.join(tmp, "tts.wav")

        async def _gen():
            c = edge_tts.Communicate(
                text, voice=voice, rate=rate,
                connect_timeout=5, receive_timeout=6,
                max_retries=1, retry_delay=0.5)
            await c.save(mp3)

        t0 = _now()
        try:
            asyncio.run(_gen())
            t1 = _now()

            ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
            subprocess.run(
                [ffmpeg, "-y", "-i", mp3, "-ar", str(SAMPLE_RATE), "-ac", "1",
                 "-sample_fmt", "s16", wav],
                check=True, capture_output=True)
            t2 = _now()

            wf = wave.open(wav, "rb")
            nch, fr, nframes, sw = wf.getnchannels(), wf.getframerate(), \
                                   wf.getnframes(), wf.getsampwidth()
            raw = wf.readframes(nframes)
            wf.close()
            t3 = _now()
            if nch != 1 or fr != SAMPLE_RATE or sw != 2:
                raise ValueError(f"TTS wav 规格不符: {nch}ch/{fr}Hz/{sw}byte")
            log(f"[TTS] 分段 edge={_ms(t0, t1)} ffmpeg={_ms(t1, t2)} "
                f"read={_ms(t2, t3)} total={_ms(t0, t3)}")
            return list(struct.unpack(f"<{len(raw)//2}h", raw))
        except Exception as e:
            last_err = e
            log(f"[TTS] 第{attempt + 1}次合成失败: {e}")
            if attempt < retries:
                backoff = 1.0 + attempt * 0.5  # 退避：第1次失败后 1.0s，第2次失败后 1.5s
                log(f"[TTS] 退避 {backoff:.1f}s 后重试")
                time.sleep(backoff)

    log(f"[TTS] 全部重试失败: {last_err}")
    return None


def stream_pcm_chunks(text, voice=VOICE, rate=RATE):
    """流式合成：逐块 yield 16k/单声道/s16le PCM 字节。

    管线：edge-tts stream() 逐段吐 mp3 -> ffmpeg 管道解码 -> stdout 连续 PCM。
    与整段 synthesize 不同，不必等整段文本合成完，首批 PCM 到即可组帧下发。
    生成器对象上挂 .proc，便于上层在打断时 kill ffmpeg。
    任何阶段失败抛异常，由上层回退整段 synthesize()。
    """
    if not text or not text.strip():
        raise ValueError("TTS 文本为空")

    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
    proc = subprocess.Popen(
        [ffmpeg, "-hide_banner", "-loglevel", "error", "-i", "pipe:0",
         "-ar", str(SAMPLE_RATE), "-ac", "1", "-sample_fmt", "s16",
         "-f", "s16le", "pipe:1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    async def _feed():
        comm = edge_tts.Communicate(
            text, voice=voice, rate=rate,
            connect_timeout=5, receive_timeout=6,
            max_retries=1, retry_delay=0.5)
        async for chunk in comm.stream():
            if chunk["type"] != "audio":
                continue
            # ffmpeg 被打断/提前退出后 stdin 管道已关闭，写会抛 OSError，直接停止喂数据即可
            if proc.poll() is not None:
                break
            try:
                proc.stdin.write(chunk["data"])
            except (OSError, ValueError):
                break
        try:
            proc.stdin.close()
        except OSError:
            pass

    def _writer():
        try:
            asyncio.run(_feed())
        except Exception:
            try:
                proc.stdin.close()
            except OSError:
                pass

    threading.Thread(target=_writer, daemon=True).start()

    def _gen():
        try:
            while True:
                buf = proc.stdout.read(2048)
                if not buf:
                    break
                yield buf
            proc.wait()
            if proc.returncode != 0:
                raise RuntimeError(f"ffmpeg 退出码 {proc.returncode}")
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.stdout.close()

    return proc, _gen()
