# -*- coding: utf-8 -*-
import wave, struct, math, sys

p = sys.argv[1] if len(sys.argv) > 1 else r"D:\temp\httpd\uploads\voice_008.wav"
w = wave.open(p, "rb")
nch, fr, nframes, sw = w.getnchannels(), w.getframerate(), w.getnframes(), w.getsampwidth()
raw = w.readframes(nframes); w.close()
samples = struct.unpack(f"<{len(raw)//2}h", raw)
print(f"file={p} rate={fr} frames={len(samples)} dur={len(samples)/fr:.2f}s")
win = int(0.050*fr)
for i in range(0, len(samples), win):
    seg = samples[i:i+win]
    pk = max(abs(x) for x in seg)
    rms = math.sqrt(sum(x*x for x in seg)/len(seg))
    print(f"  t={i/fr*1000:5.0f}ms peak={pk:6d} rms={rms:7.1f}")
