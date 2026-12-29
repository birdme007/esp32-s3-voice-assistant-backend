# -*- coding: utf-8 -*-
# edge-tts 合成“我在”，ffmpeg 转 16k/单声道/s16 WAV
import asyncio
import subprocess
import imageio_ffmpeg
import edge_tts

TXT = "我在"
VOICE = "zh-CN-XiaoxiaoNeural"
RATE = "-10%"
MP3 = r"D:\temp\httpd\wake_reply.mp3"
WAV = r"D:\temp\httpd\wake_reply.wav"


async def main():
    c = edge_tts.Communicate(TXT, voice=VOICE, rate=RATE)
    await c.save(MP3)

    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
    subprocess.run(
        [ffmpeg, "-y", "-i", MP3, "-ar", "16000", "-ac", "1",
         "-sample_fmt", "s16", WAV],
        check=True, capture_output=True)
    print("saved:", WAV)


asyncio.run(main())
