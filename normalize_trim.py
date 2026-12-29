# -*- coding: utf-8 -*-
# 归一化响度(峰值->28000，削波保护) + 裁剪头尾静音，覆盖 wake_reply.wav
import wave, struct, math

p = r"D:\temp\httpd\wake_reply.wav"
w = wave.open(p, "rb")
nch, fr, nframes, sw = w.getnchannels(), w.getframerate(), w.getnframes(), w.getsampwidth()
raw = w.readframes(nframes)
w.close()

samples = list(struct.unpack(f"<{len(raw)//2}h", raw))

# 1) 增益归一化
peak = max(abs(x) for x in samples)
target = 28000.0
scale = target / peak if peak > 0 else 1.0
gained = [max(-32767, min(32767, int(round(x * scale)))) for x in samples]

# 2) 裁剪头尾静音
th = 20
start = next((i for i, x in enumerate(gained) if abs(x) > th), 0)
end = next((i for i in range(len(gained)-1, -1, -1) if abs(gained[i]) > th), len(gained)-1)
head_pad = int(0.050 * fr)
tail_pad = int(0.100 * fr)
start = max(0, start - head_pad)
end = min(len(gained), end + 1 + tail_pad)
trim = gained[start:end]

out_raw = struct.pack(f"<{len(trim)}h", *trim)
wh = wave.open(p, "wb")
wh.setnchannels(1); wh.setframerate(fr); wh.setsampwidth(sw)
wh.writeframes(out_raw); wh.close()

peak2 = max(abs(x) for x in trim)
rms = math.sqrt(sum(x*x for x in trim)/len(trim))
print(f"scale={scale:.2f} frames={len(trim)} duration={len(trim)/fr:.2f}s peak={peak2} rms={rms:.1f}")
