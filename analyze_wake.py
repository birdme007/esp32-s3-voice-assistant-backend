# -*- coding: utf-8 -*-
import wave, struct, sys, math

p = r"D:\temp\httpd\wake_reply.wav"
w = wave.open(p, "rb")
nch, fr, nframes, sw = w.getnchannels(), w.getframerate(), w.getnframes(), w.getsampwidth()
raw = w.readframes(nframes)
w.close()

samples = struct.unpack(f"<{len(raw)//2}h", raw)
peak = max(abs(x) for x in samples)
rms = math.sqrt(sum(x*x for x in samples)/len(samples))
dur = nframes / fr
print(f"file={p}")
print(f"channels={nch} rate={fr} width={sw}bit frames={nframes} duration={dur:.2f}s")
print(f"peak={peak} rms={rms:.1f}")
# 首尾静音边界（非零阈值）
th = 20
start = next((i for i, x in enumerate(samples) if abs(x) > th), None)
end = next((i for i in range(len(samples)-1, -1, -1) if abs(samples[i]) > th), None)
print(f"first_nonzero={start} last_nonzero={end} head_sil={start/fr*1000:.0f}ms tail_sil={(len(samples)-1-end)/fr*1000:.0f}ms")
