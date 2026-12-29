# -*- coding: utf-8 -*-
# 独立 UDP 下行人声测试：绕开后端/MQTT，直接向板子 8081 发指定 wav 人声
# 用法: py udp_down_test.py [板子IP] [wav路径]
import socket, struct, sys, time, wave, os

BOARD_IP = sys.argv[1] if len(sys.argv) > 1 else "192.168.43.8"
WAV_PATH = sys.argv[2] if len(sys.argv) > 2 else r"D:\temp\httpd\wake_reply.wav"
PORT = 8081
SR = 16000
FRAME_GROUPS = 640          # 40ms = 1280 字节 payload
SSRC = 0x12345678


def load_wav(path):
    wf = wave.open(path, "rb")
    nch, fr, nframes, sw = wf.getnchannels(), wf.getframerate(), \
                           wf.getnframes(), wf.getsampwidth()
    raw = wf.readframes(nframes)
    wf.close()
    if nch != 1 or fr != SR or sw != 2:
        raise ValueError(f"wav 规格不符: {nch}ch/{fr}Hz/{sw}byte，需 1ch/16000Hz/16bit")
    return list(struct.unpack(f"<{len(raw)//2}h", raw))


def build_pkg(seq, ts, payload):
    return struct.pack(">BBHIII", 0x01, 0x00, len(payload), SSRC, ts, seq) + payload


def main():
    samples = load_wav(WAV_PATH)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    seq = 0
    ts = 0
    for off in range(0, len(samples), FRAME_GROUPS):
        frame = samples[off:off + FRAME_GROUPS]
        if len(frame) < FRAME_GROUPS:
            frame = frame + [0] * (FRAME_GROUPS - len(frame))
        payload = struct.pack(f"<{len(frame)}h", *frame)
        sock.sendto(build_pkg(seq, ts, payload), (BOARD_IP, PORT))
        seq += 1
        ts += FRAME_GROUPS
        time.sleep(0.040)
    sock.close()
    print(f"已发 {seq} 帧 {os.path.basename(WAV_PATH)} 到 {BOARD_IP}:{PORT}")


if __name__ == "__main__":
    main()
