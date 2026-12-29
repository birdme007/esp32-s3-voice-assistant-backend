# -*- coding: utf-8 -*-
# 把 wake_reply.wav 的 PCM 转成 C 数组头文件（跳过 44 字节 WAV 头）
import wave, struct

src = r"D:\temp\httpd\wake_reply.wav"
hdr = r"D:\temp\httpd\wake_reply_data.h"

w = wave.open(src, "rb")
nch, fr, nframes, sw = w.getnchannels(), w.getframerate(), w.getnframes(), w.getsampwidth()
raw = w.readframes(nframes)
w.close()

assert nch == 1 and fr == 16000 and sw == 2, f"规格不符: {nch}ch/{fr}Hz/{sw}byte"
samples = struct.unpack(f"<{len(raw)//2}h", raw)
n = len(samples)

lines = []
lines.append("#ifndef WAKE_REPLY_DATA_H")
lines.append("#define WAKE_REPLY_DATA_H")
lines.append("#include <stdint.h>")
lines.append(f"#define WAKE_REPLY_SAMPLES  {n}")
lines.append(f"#define WAKE_REPLY_RATE     {fr}")
lines.append("static const int16_t wake_reply_pcm[WAKE_REPLY_SAMPLES] = {")
row = 8
for i in range(0, n, row):
    chunk = ",".join(str(x) for x in samples[i:i+row])
    lines.append("    " + chunk + ",")
lines.append("};")
lines.append("")
lines.append("#endif /* WAKE_REPLY_DATA_H */")

with open(hdr, "w", encoding="utf-8") as f:
    f.write("\n".join(lines))

print(f"samples={n} bytes={n*2} -> {hdr}")
