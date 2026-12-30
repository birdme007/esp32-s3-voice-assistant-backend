# -*- coding: utf-8 -*-
r"""
第一版闭环后台（含全链路耗时打点）：
  - MQTT：回握手，解析 listen/abort/goodbye，设备表按 session_id 关联
  - UDP 8080：收板子上行 PCM，按 listen start/stop 切分一轮，落盘 WAV
  - STT：火山 seedasr.auc 识别文本（API key 走环境变量 ASR_API_KEY）
  - LLM：DeepSeek 带工具决策（chat_with_tools）
  - UDP 8081：tts start -> edge-tts 合成 -> UDP 下发 -> tts stop

运行：python backend_full_loop.py
"""
import json
import os
import socket
import struct
import threading
import time
import uuid
import wave

import paho.mqtt.client as mqtt

from asr_volc import recognize as asr_recognize
from asr_sauc import SaucRealtime, SaucError
from tts_edge import synthesize as tts_synthesize, stream_pcm_chunks
import llm

# ============ 配置 ============
BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883
PUB_TOPIC = "device-server"
SUB_PREFIX = "devices/p2p/"

BOARD_IP = None          # 下行目的 IP：由最近一个上行包对端动态回填，不写死；None=尚未收到上行包
BOARD_IP_LOCK = threading.Lock()
UDP_UP_PORT = 8080      # 后端收板子上行
UDP_DOWN_PORT = 8081     # 板子收后端下行

# 本机局域网 IP：握手回包要告诉板端 UDP 服务器地址；MQTT 连本机用 127.0.0.1，不能混用
def _local_lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # 不真正建连，仅借助 UDP 路由表选出出口网卡 IP
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()

LAN_IP = _local_lan_ip()

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SAVE_DIR = os.path.join(_BASE_DIR, "uploads")
REPLY_WAV = os.path.join(_BASE_DIR, "clean_voice_trim.wav")

# 下行模式：text=只下发 llm 文本；tts=edge-tts 合成语音 UDP 下发；audio=UDP 播固定 wav
DOWNLINK_MODE = "tts"

SAMPLE_RATE = 16000
FRAME_GROUPS = 640       # 40ms = 1280 字节 payload
HEADER_LEN = 16
SSRC = 0x12345678
PRELOAD_FRAMES = 20
PRELOAD_SLEEP = 0.020
PKT_SLEEP = 0.035

# P1 资源回收 / 诊断参数
KEEP_WAVS = 50            # uploads 只保留最近 N 个录音
IDLE_SESSION_TTL = 300    # 空闲会话超时（秒）：超时回收映射与对话历史
REAP_INTERVAL = 60        # 后台回收/诊断打印周期（秒）
# ==============================

devices = {}              # session_id -> device_id
last_did = None           # 最近一次握手的设备（单设备兜底，session 映射 miss 时用）
recording = False
pcm_buf = bytearray()
save_idx = 0
buf_lock = threading.Lock()

# Realtime 流式 ASR 会话：一轮一会话；失败本轮降级 AUC 标准版
USE_SAUC = True
sauc_session = None
sauc_lock = threading.Lock()

# 下行播报打断：abort 置位可中断正在跑的下发 worker；代次号隔离新旧两段播报
downlink_lock = threading.Lock()
abort_event = threading.Event()
active_downlink_gen = 0

# 上行诊断：首包序号、序号连续性、未录音期间被挡的包数
last_up_seq = 0xFFFFFFFF
first_up_seq = None
pre_recv = 0

# 会话活动时间（sid -> 最近报文时间戳），用于空闲回收；上行坏包/丢包累计计数
session_last_active = {}
diag_lock = threading.Lock()
bad_pkt_count = 0       # 报文太短 / 长度不符被丢弃的包数
gap_lost_count = 0     # seq gap 累计丢失的采样包数

DEBUG_MSG = True          # 调试期打印上行 topic/payload；定位完成后可改 False

# 本轮链路时间锚点（MQTT 回调线程内串行写，无需额外锁）
seg = {}

# 待播报的工具调用上下文：动作类工具结果回来后，在 mcp 分支触发播报
# messages/tool_call_id/arguments 用于工具结果回喂 LLM 的第二轮调用
pending_tool = {"did": None, "sid": None, "tool_name": None, "user_text": None,
                "messages": None, "tool_call_id": None, "arguments": None}
pending_tool_lock = threading.Lock()

# MCP 握手/发现：请求 id 计数器（initialize=1, tools/list=2, tools/call 从 3 起）
# board_specs: 板端 tools/list 上报的工具清单，全名 -> {description, inputSchema}
mcp_next_id = 3
board_specs = {}


# ---------- 时间戳 / 日志辅助 ----------
def _now():
    return time.time()


def _ts(ts):
    return f"{time.strftime('%H:%M:%S', time.localtime(ts))}.{int((ts % 1) * 1000):03d}"


def log(msg):
    print(f"[{_ts(_now())}] {msg}", flush=True)


def ms(a, b):
    return f"{(b - a) * 1000:.0f}ms"


def resolve_did(m, sid):
    """从上行报文解析设备标识：payload 自带 client_id/mac/device_id 优先，
    其次 session 映射，最后兜底最近握手设备（单设备场景）。"""
    did = m.get("client_id") or m.get("mac") or m.get("device_id")
    if did:
        return did
    if sid and sid in devices:
        return devices[sid]
    return last_did if last_did else "?"


# ---------- WAV 落盘 ----------
def build_wav_header(pcm_len):
    h = bytearray(44)
    h[0:4] = b"RIFF"
    h[4:8] = (36 + pcm_len).to_bytes(4, "little")
    h[8:12] = b"WAVE"
    h[12:16] = b"fmt "
    h[16:20] = (16).to_bytes(4, "little")
    h[20:22] = (1).to_bytes(2, "little")
    h[22:24] = (1).to_bytes(2, "little")
    h[24:28] = SAMPLE_RATE.to_bytes(4, "little")
    h[28:32] = (SAMPLE_RATE * 1 * 2).to_bytes(4, "little")
    h[32:36] = (1 * 2).to_bytes(2, "little")
    h[34:36] = (16).to_bytes(2, "little")
    h[36:40] = b"data"
    h[40:44] = pcm_len.to_bytes(4, "little")
    return h


def _rotate_wavs():
    """uploads 只保留最近 KEEP_WAVS 个录音，超出删最旧（文件名序号即时间序）。"""
    try:
        files = [os.path.join(SAVE_DIR, f) for f in os.listdir(SAVE_DIR)
                 if f.startswith("voice_") and f.endswith(".wav")]
        files.sort()
        for old in files[:len(files) - KEEP_WAVS]:
            try:
                os.remove(old)
            except OSError:
                pass
    except OSError as e:
        log(f"[SAVE] 录音清理跳过: {e}")


def save_wav():
    global save_idx
    with buf_lock:
        pcm = bytes(pcm_buf)
        pcm_buf.clear()
    if not pcm:
        log("[SAVE] 空缓冲，未落盘")
        return None
    os.makedirs(SAVE_DIR, exist_ok=True)
    fname = os.path.join(SAVE_DIR, f"voice_{save_idx:03d}.wav")
    with open(fname, "wb") as f:
        f.write(build_wav_header(len(pcm)) + pcm)
    log(f"[SAVE] {fname} PCM={len(pcm)} bytes ({len(pcm)//2/SAMPLE_RATE:.2f}s)")
    save_idx += 1
    _rotate_wavs()
    return fname


# ---------- 下行组包 ----------
def build_pkg(seq, ts, payload):
    return struct.pack(">BBHIII", 0x01, 0x00, len(payload), SSRC, ts, seq) + payload


def load_reply_samples():
    wf = wave.open(REPLY_WAV, "rb")
    nch, fr, nframes, sw = wf.getnchannels(), wf.getframerate(), \
                           wf.getnframes(), wf.getsampwidth()
    raw = wf.readframes(nframes)
    wf.close()
    if nch != 1 or fr != SAMPLE_RATE or sw != 2:
        raise ValueError(f"回复 wav 规格不符: {nch}ch/{fr}Hz/{sw}byte")
    return list(struct.unpack(f"<{len(raw)//2}h", raw))


def reply_text_downlink(client, did, sid, reply_text):
    """文本下发：只通过 MQTT 发 llm 文本，不走 UDP 语音。"""
    topic = SUB_PREFIX + did
    if not reply_text:
        reply_text = "文本下发测试"
    msg = {"type": "llm", "emotion": "happy", "session_id": sid, "text": reply_text}
    client.publish(topic, json.dumps(msg, ensure_ascii=False), qos=0)
    log(f"[DOWN] {topic} <- llm text: {reply_text}")


def _downlink_gen_active(gen):
    """代次号校验：当前活跃播报是否仍是本段 worker。"""
    with downlink_lock:
        return active_downlink_gen == gen


def reply_downlink(mqtt_client, did, sid, reply_text):
    """回调线程入口：起独立 worker 线程做合成+UDP 下发，避免阻塞 on_message。"""
    global active_downlink_gen
    with downlink_lock:
        active_downlink_gen += 1
        gen = active_downlink_gen
        abort_event.clear()
    threading.Thread(target=_downlink_worker,
                     args=(mqtt_client, did, sid, reply_text, gen),
                     daemon=True).start()


def _downlink_worker(mqtt_client, did, sid, reply_text, gen):
    """独立线程：优先流式 TTS 边合成边 UDP 下发；流式启动失败回退整段合成。
    命中 abort 或被新一轮播报取代即停止。"""
    reply_text_downlink(mqtt_client, did, sid, reply_text)

    topic = SUB_PREFIX + did
    stop_msg = {"type": "tts", "state": "stop", "session_id": sid}
    t_tts0 = _now()

    # ---- 优先尝试流式管线：edge stream -> ffmpeg pipe -> 边收 PCM 边下发 ----
    stream_proc = None
    pcm_gen = None
    try:
        if reply_text:
            stream_proc, pcm_gen = stream_pcm_chunks(reply_text)
    except Exception as e:
        log(f"[DOWN] 流式 TTS 启动失败，回退整段: {e}")
        stream_proc, pcm_gen = None, None

    if pcm_gen is not None:
        # 流式启动即被打断
        if abort_event.is_set() or not _downlink_gen_active(gen):
            log("[DOWN] 流式启动即被打断，不下发")
            if stream_proc and stream_proc.poll() is None:
                stream_proc.kill()
            mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
            return

        with BOARD_IP_LOCK:
            dst_ip = BOARD_IP
        if not dst_ip:
            log("[DOWN] 尚未收到上行包、板子地址未回填，跳过 UDP 下发")
            if stream_proc and stream_proc.poll() is None:
                stream_proc.kill()
            mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
            return

        start_msg = {"type": "tts", "state": "start", "session_id": sid,
                     "text": reply_text or "回复"}
        mqtt_client.publish(topic, json.dumps(start_msg, ensure_ascii=False), qos=0)
        log(f"[DOWN] {topic} <- tts start (streaming)")

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        seq = 0
        ts = 0
        t_first = None
        aborted = False
        stream_failed = False
        pcm_acc = bytearray()
        try:
            for chunk in pcm_gen:
                pcm_acc.extend(chunk)
                while len(pcm_acc) >= FRAME_GROUPS * 2:
                    if abort_event.is_set() or not _downlink_gen_active(gen):
                        aborted = True
                        break
                    frame_bytes = bytes(pcm_acc[:FRAME_GROUPS * 2])
                    del pcm_acc[:FRAME_GROUPS * 2]
                    frame = list(struct.unpack(f"<{FRAME_GROUPS}h", frame_bytes))
                    payload = struct.pack(f"<{FRAME_GROUPS}h", *frame)
                    sock.sendto(build_pkg(seq, ts, payload), (dst_ip, UDP_DOWN_PORT))
                    if t_first is None:
                        t_first = _now()
                        t_stop = seg.get("t_stop")
                        log(f"[DOWN] 首包UDP发往 {dst_ip}:{UDP_DOWN_PORT}"
                            + (f" 距listen-stop={ms(t_stop, t_first)}" if t_stop else ""))
                    seq += 1
                    ts += FRAME_GROUPS
                    time.sleep(PRELOAD_SLEEP if seq <= PRELOAD_FRAMES else PKT_SLEEP)
                if aborted:
                    break

            # 尾帧不足一帧：补零补齐
            if not aborted and pcm_acc:
                rem = bytes(pcm_acc)
                n_rem = len(rem) // 2
                frame = list(struct.unpack(f"<{n_rem}h", rem)) \
                    + [0] * (FRAME_GROUPS - n_rem)
                payload = struct.pack(f"<{FRAME_GROUPS}h", *frame)
                sock.sendto(build_pkg(seq, ts, payload), (dst_ip, UDP_DOWN_PORT))
                seq += 1
        except Exception as e:
            log(f"[DOWN] 流式下发中断: {e}")
            aborted = True
            stream_failed = True
        finally:
            if stream_proc and stream_proc.poll() is None:
                stream_proc.kill()
            sock.close()

        t_done = _now()
        if stream_failed:
            # 流式故障（edge/ffmpeg 异常）：不补 stop、不返回，落到下方整段路径重发
            log(f"[DOWN] 流式故障，回退整段合成: 已发 {seq} 帧")
            log(f"[DOWN] 流式段耗时={ms(t_tts0, t_done)}")
        elif aborted:
            log(f"[DOWN] 被打断，已发 {seq} 帧，停止下发")
            log(f"[DOWN] TTS流式总耗时={ms(t_tts0, t_done)}")
            time.sleep(0.3)
            mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
            t_end = _now()
            t_stop = seg.get("t_stop")
            log(f"[DOWN] {topic} <- tts stop"
                + (f" 距listen-stop总耗时={ms(t_stop, t_end)}" if t_stop else ""))
            return
        else:
            log(f"[DOWN] 发完 {seq} 帧  发包段耗时={ms(t_first, t_done) if t_first else 'NA'}")
            log(f"[DOWN] TTS流式总耗时={ms(t_tts0, t_done)}")
            time.sleep(0.3)
            mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
            t_end = _now()
            t_stop = seg.get("t_stop")
            log(f"[DOWN] {topic} <- tts stop"
                + (f" 距listen-stop总耗时={ms(t_stop, t_end)}" if t_stop else ""))
            return

    # ---- 整段回退路径 ----
    # 流式故障回退到这里时，若期间已被打断/被新一轮取代，不再合成
    if abort_event.is_set() or not _downlink_gen_active(gen):
        log("[DOWN] 回退整段前已被打断，不下发")
        mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
        return
    samples = None
    if reply_text:
        samples = tts_synthesize(reply_text)
    if samples is None:
        samples = load_reply_samples()
    t_tts1 = _now()
    log(f"[DOWN] TTS合成耗时={ms(t_tts0, t_tts1)} 样本数={len(samples)}")

    # 合成完若已被打断（abort 或新一轮播报取代），不再发包，直接补 stop
    if abort_event.is_set() or not _downlink_gen_active(gen):
        log("[DOWN] 合成完成但已被打断，不下发")
        mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
        return

    start_msg = {"type": "tts", "state": "start", "session_id": sid, "text": reply_text or "回复"}
    mqtt_client.publish(topic, json.dumps(start_msg, ensure_ascii=False), qos=0)
    log(f"[DOWN] {topic} <- tts start, {len(samples)} samples")

    with BOARD_IP_LOCK:
        dst_ip = BOARD_IP
    if not dst_ip:
        log("[DOWN] 尚未收到上行包、板子地址未回填，跳过 UDP 下发")
        mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
        return

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    seq = 0
    ts = 0
    t_first = None
    aborted = False
    for off in range(0, len(samples), FRAME_GROUPS):
        if abort_event.is_set() or not _downlink_gen_active(gen):
            aborted = True
            break
        frame = samples[off:off + FRAME_GROUPS]
        if len(frame) < FRAME_GROUPS:
            frame = frame + [0] * (FRAME_GROUPS - len(frame))
        payload = struct.pack(f"<{len(frame)}h", *frame)
        sock.sendto(build_pkg(seq, ts, payload), (dst_ip, UDP_DOWN_PORT))
        if t_first is None:
            t_first = _now()
            t_stop = seg.get("t_stop")
            log(f"[DOWN] 首包UDP发往 {dst_ip}:{UDP_DOWN_PORT}"
                + (f" 距listen-stop={ms(t_stop, t_first)}" if t_stop else ""))
        seq += 1
        ts += FRAME_GROUPS
        time.sleep(PRELOAD_SLEEP if seq <= PRELOAD_FRAMES else PKT_SLEEP)
    sock.close()
    t_done = _now()
    if aborted:
        log(f"[DOWN] 被打断，已发 {seq} 帧，停止下发")
    else:
        log(f"[DOWN] 发完 {seq} 帧  发包段耗时={ms(t_first, t_done) if t_first else 'NA'}")

    time.sleep(0.3)
    mqtt_client.publish(topic, json.dumps(stop_msg, ensure_ascii=False), qos=0)
    t_end = _now()
    t_stop = seg.get("t_stop")
    log(f"[DOWN] {topic} <- tts stop"
        + (f" 距listen-stop总耗时={ms(t_stop, t_end)}" if t_stop else ""))


def _stt_llm_worker(mqtt_client, did, sid, fname, t_stop, sauc_sess=None):
    """独立线程：ASR -> 首轮 LLM -> 工具分发/下行播报，避免阻塞 paho 回调线程。"""
    # ---- ASR ----
    text = None
    t_asr0 = _now()
    if sauc_sess is not None:
        try:
            text = sauc_sess.finish(timeout=5.0)
            log(f"[ASR] realtime 定稿 text={text}")
        except Exception as e:
            log(f"[ASR] realtime 失败，回退 AUC: {e}")
            text = None
        finally:
            try:
                sauc_sess.close()
            except Exception:
                pass
    if not text:
        try:
            text = asr_recognize(fname, uid=did)
        except Exception as e:
            log(f"[STT] 识别失败: {e}")
    t_asr1 = _now()
    if text:
        log(f"[STT] 识别结果: {text}  ASR耗时={ms(t_asr0, t_asr1)}")
    else:
        log(f"[STT] (占位) 未配置凭证或识别为空，音频已存: {fname}  ASR耗时={ms(t_asr0, t_asr1)}")

    # ---- LLM ----
    reply_text = None
    tool_dispatched = False
    t_llm0 = _now()
    if text:
        result = llm.chat_with_tools(text, tools=build_llm_tools(), sid=sid)
        t_llm1 = _now()
        if result and result["type"] == "tool":
            log(f"[LLM] tool_calls={result['tool_name']} args={result['arguments']}"
                f"  LLM耗时={ms(t_llm0, t_llm1)}")

            # 日期类工具后端本地算，不发板端、不等回包
            if result["tool_name"] == "get_date":
                date_text = _date_phrase(result["arguments"].get("days"))
                llm.record_turn(sid, text, date_text)
                reply_downlink(mqtt_client, did, sid, date_text)
                tool_dispatched = True
            else:
                publish_mcp_call(mqtt_client, did, sid,
                                 result["tool_name"], result["arguments"])
                with pending_tool_lock:
                    pending_tool.update(did=did, sid=sid,
                                        tool_name=result["tool_name"],
                                        user_text=text,
                                        messages=result.get("messages"),
                                        tool_call_id=result.get("tool_call_id"),
                                        arguments=result.get("arguments"))
                tool_dispatched = True
        elif result is None:
            log("[LLM] 返回空（调用失败），按失败兜底")
            reply_text = "我这边有点卡，没回答好，再说一遍"
        elif result.get("content"):
            log(f"[LLM] text回复  LLM耗时={ms(t_llm0, t_llm1)}  content={result['content']}")
            reply_text = result["content"]
            llm.record_turn(sid, text, reply_text)
        else:
            reply_text = f"收到你说的：{text}"
    else:
        t_llm1 = t_llm0
        reply_text = "没听清，请再说一遍"
    seg["t_llm_done"] = t_llm1
    log(f"[FLOW] ASR={ms(t_asr0, t_asr1)} LLM={ms(t_llm0, t_llm1)} "
        f"累计stop→LLM完成={ms(t_stop, t_llm1) if t_stop else 'NA'}")

    if not tool_dispatched:
        if DOWNLINK_MODE == "text":
            reply_text_downlink(mqtt_client, did, sid, reply_text)
        elif DOWNLINK_MODE == "tts":
            reply_downlink(mqtt_client, did, sid, reply_text)
        else:
            reply_downlink(mqtt_client, did, sid, None)


# 工具元数据：下划线名(给 LLM) -> 板端 MCP 全名 / 触发引导语 / 兜底 parameters
# 板端 tools/list 未带参数 schema 时，用这里的兜底；板端已带则优先板端 schema。
TOOL_META = {
    "light_set_rgb": {
        "mcp_name": "self.light.set_rgb",
        "description": "点亮板载 WS2812 彩灯，设置 RGB 颜色。当用户要求开灯、亮灯、改颜色、变色、变红灯、变绿灯、变蓝灯、调成某颜色时调用。",
        "parameters": {
            "type": "object",
            "properties": {
                "r": {"type": "integer", "description": "红色分量 0-255", "minimum": 0, "maximum": 255},
                "g": {"type": "integer", "description": "绿色分量 0-255", "minimum": 0, "maximum": 255},
                "b": {"type": "integer", "description": "蓝色分量 0-255", "minimum": 0, "maximum": 255},
            },
            "required": ["r", "g", "b"],
        },
    },
    "light_off": {
        "mcp_name": "self.light.off",
        "description": "关闭板载彩灯。当用户要求关灯、熄灯、关掉灯、灭灯时调用。",
        "parameters": {"type": "object", "properties": {}, "required": []},
    },
    "get_time": {
        "mcp_name": "self.device.get_time",
        "description": "查询当前时刻几点几分。当用户问现在几点、几点几分、什么时刻时调用。",
        "parameters": {"type": "object", "properties": {}, "required": []},
    },
    "get_date": {
        "mcp_name": "self.device.get_date",
        "description": "查询某一天的日期、星期几，以及当天的节气或法定节日。当用户问今天/明天/后天/大后天/昨天几号、星期几、什么日子、什么节气、什么节日时调用；用 days 表示相对今天的偏移天数（今天0、明天1、后天2、大后天3、昨天-1）。",
        "parameters": {
            "type": "object",
            "properties": {
                "days": {"type": "integer", "description": "相对今天的天数偏移：0=今天，1=明天，2=后天，3=大后天，-1=昨天，缺省0"},
            },
            "required": [],
        },
    },
    "get_temperature": {
        "mcp_name": "self.device.get_temperature",
        "description": "查询当前环境温度（单位摄氏度）。当用户问现在多少度、温度多少、热不热、冷不冷时调用。",
        "parameters": {"type": "object", "properties": {}, "required": []},
    },
    "set_volume": {
        "mcp_name": "self.audio.set_volume",
        "description": "设置播报音量。当用户要求调大音量、调小音量、静音、把声音调到多少时调用。",
        "parameters": {
            "type": "object",
            "properties": {
                "volume": {"type": "integer", "description": "音量 0-100", "minimum": 0, "maximum": 100},
            },
            "required": ["volume"],
        },
    },
}

# 模型下划线工具名 -> 小智风格 MCP 工具名
MCP_TOOL_MAP = {k: v["mcp_name"] for k, v in TOOL_META.items()}

# 查询类工具：成功播板端回的文本；日期类已改后端本地算，不再走板端回包
QUERY_TOOLS = {"get_time"}

# 回喂类工具：板端返回原始数值/JSON，结果回来后作为 role=tool 二次调用 LLM 组织句子。
# 其余工具（板端已出成品文案）仍走直出/固定话术，不进第二轮。
FEEDBACK_TOOLS = {"get_temperature"}


def build_llm_tools():
    """按板端 tools/list 实际注册的工具组装 LLM 工具声明。
    板端没注册的工具不下发；参数 schema 优先板端 inputSchema，缺省用后端兜底。"""
    tools = []
    for llm_name, meta in TOOL_META.items():
        spec = board_specs.get(meta["mcp_name"])
        if spec is None:
            continue  # 板端未注册，不下发
        parameters = spec.get("inputSchema") or meta["parameters"]
        tools.append({
            "type": "function",
            "function": {
                "name": llm_name,
                "description": meta["description"],
                "parameters": parameters,
            },
        })
    return tools


def publish_mcp_request(client, did, sid, method, params, req_id):
    """通用 MCP JSON-RPC 请求：initialize / tools/list / tools/call 复用。"""
    topic = SUB_PREFIX + did
    payload = {"jsonrpc": "2.0", "method": method, "id": req_id, "params": params}
    msg = {"session_id": sid, "type": "mcp", "payload": payload}
    client.publish(topic, json.dumps(msg, ensure_ascii=False), qos=0)
    log(f"[DOWN] {topic} <- mcp {method} id={req_id} params={params}")


def publish_mcp_initialize(client, did, sid):
    publish_mcp_request(client, did, sid, "initialize", {"capabilities": {}}, 1)


def publish_mcp_tools_list(client, did, sid):
    publish_mcp_request(client, did, sid, "tools/list",
                        {"cursor": "", "withUserTools": False}, 2)


def publish_mcp_call(client, did, sid, tool_name, arguments):
    global mcp_next_id
    mcp_name = MCP_TOOL_MAP.get(tool_name)
    if not mcp_name:
        log(f"[DOWN] 未映射的工具: {tool_name}")
        return
    req_id = mcp_next_id
    mcp_next_id += 1
    publish_mcp_request(client, did, sid, "tools/call",
                        {"name": mcp_name, "arguments": arguments}, req_id)


def _holiday_text(v):
    """法定节日字段归一为文本，兼容 str / list，空值返回空串。"""
    if isinstance(v, (list, tuple)):
        return "、".join(str(x) for x in v if x)
    return str(v) if v else ""


_WEEK_CN = ["星期一", "星期二", "星期三", "星期四", "星期五", "星期六", "星期日"]
_DATE_PREFIX = {0: "今天", 1: "明天", 2: "后天", 3: "大后天", -1: "昨天"}


def calendar_tail(target_date):
    """指定日期的节气 + 法定节日追加话术；命中才返回，库不可用或未命中返回空串。"""
    try:
        import cnlunar
        lunar = cnlunar.Lunar(target_date)
        parts = []
        term = lunar.todaySolarTerms
        if term and term != "无":
            parts.append(term)
        holiday = _holiday_text(lunar.get_legalHolidays())
        if holiday:
            parts.append(holiday)
        return ("，" + "，".join(parts)) if parts else ""
    except Exception as e:
        log(f"[CAL] 节气/节日查询跳过: {e}")
        return ""


def _date_phrase(days):
    """后端本地按相对天数算日期/星期/节气/节日，直接出播报话术；不回板端。"""
    import datetime
    try:
        offset = int(days) if days is not None else 0
    except (TypeError, ValueError):
        offset = 0
    offset = max(-30, min(60, offset))
    target = datetime.datetime.now() + datetime.timedelta(days=offset)

    prefix = _DATE_PREFIX.get(offset, "")
    base = f"{target.month}月{target.day}日，{_WEEK_CN[target.weekday()]}"
    tail = calendar_tail(target)
    text = f"{prefix}是{base}{tail}。" if prefix else f"{base}{tail}。"
    log(f"[CAL] 本地日期话术 days={offset} -> {text}")
    return text


def speak_tool_result(client, ok, rtext):
    """回调入口：起独立线程拼话术/二次 LLM/播报，避免阻塞 paho 回调线程。"""
    threading.Thread(target=_speak_tool_result_worker,
                     args=(client, ok, rtext), daemon=True).start()


def _speak_tool_result_worker(client, ok, rtext):
    """板端工具 result 回来后，按成败拼话术并 TTS 播报。"""
    with pending_tool_lock:
        ctx = dict(pending_tool)
        pending_tool.update(did=None, sid=None, tool_name=None, user_text=None,
                            messages=None, tool_call_id=None, arguments=None)

    if not ctx["did"]:
        log("[TOOL] 无待播报上下文，跳过播报")
        return

    name = ctx["tool_name"]

    # 回喂类工具：把板端结果作为 role=tool 二次调用 LLM，用生成文本播报；失败降级固定话术
    if name in FEEDBACK_TOOLS and ok and ctx.get("messages"):
        t0 = _now()
        reply = llm.chat_with_tool_result(ctx["messages"], name,
                                          ctx.get("tool_call_id"),
                                          ctx.get("arguments"), rtext)
        t1 = _now()
        if reply:
            log(f"[TOOL] 回喂二次生成: {reply}  LLM耗时={ms(t0, t1)}")
            llm.record_turn(ctx["sid"], ctx.get("user_text"), reply)
            reply_downlink(client, ctx["did"], ctx["sid"], reply)
            return
        log("[TOOL] 回喂二次调用无结果，降级固定话术")

    if name in FEEDBACK_TOOLS:
        # 回喂二次生成失败的兜底：不播机器 JSON，按成败给通用句
        text = "抱歉，操作没成功" if not ok else "暂时没组织好回答，请再说一次"
        log(f"[TOOL] 回喂兜底播报: {text} (ok={ok} reply={rtext})")
        reply_downlink(client, ctx["did"], ctx["sid"], text)
        return

    if name in QUERY_TOOLS:
        if not ok:
            text = "时间还没准备好，请稍等"
        else:
            text = rtext or "现在时间已查到"
            llm.record_turn(ctx["sid"], ctx.get("user_text"), text)
    elif ok:
        text = ("好的，灯已经关了" if name == "light_off"
                else "好的，音量已经调好" if name == "set_volume"
                else "好的，灯已经调好")
    else:
        text = "抱歉，操作没成功"
    log(f"[TOOL] 播报: {text} (ok={ok} reply={rtext})")
    reply_downlink(client, ctx["did"], ctx["sid"], text)


# ---------- UDP 上行收包 ----------
def udp_recv_thread():
    global first_up_seq, last_up_seq, pre_recv, BOARD_IP
    global bad_pkt_count, gap_lost_count
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", UDP_UP_PORT))
    log(f"[UDP] 上行监听 0.0.0.0:{UDP_UP_PORT}")
    while True:
        try:
            raw, addr = sock.recvfrom(4096)
        except Exception:
            continue
        if len(raw) < HEADER_LEN:
            with diag_lock:
                bad_pkt_count += 1
            log(f"[BAD] 报文太短 len={len(raw)}")
            continue
        payload_len = int.from_bytes(raw[2:4], "big")
        seq = int.from_bytes(raw[12:16], "big")
        payload = raw[HEADER_LEN:]
        if len(payload) != payload_len:
            with diag_lock:
                bad_pkt_count += 1
            log(f"[BAD] seq={seq} 长度不符 hdr={payload_len} actual={len(payload)}")
            continue

        # 用上行包对端地址回填下行目的 IP，板子 DHCP 换地址也能自动跟上
        peer_ip = addr[0]
        with BOARD_IP_LOCK:
            if BOARD_IP != peer_ip:
                BOARD_IP = peer_ip
                log(f"[UDP] 板子地址回填 {peer_ip}")
        with buf_lock:
            if recording:
                if first_up_seq is None:
                    first_up_seq = seq
                    seg["t_first_up"] = _now()
                    t_start = seg.get("t_listen_start")
                    log(f"[UDP] 上行首包 seq={seq}"
                        + (f" 距listen-start={ms(t_start, seg['t_first_up'])}" if t_start else ""))
                if last_up_seq != 0xFFFFFFFF and seq != last_up_seq + 1:
                    lost = seq - last_up_seq - 1
                    with diag_lock:
                        gap_lost_count += lost
                    log(f"[UDP] seq gap expect={last_up_seq + 1} got={seq} lost={lost}")
                last_up_seq = seq
                pcm_buf.extend(payload)
                with sauc_lock:
                    sess = sauc_session
                if sess is not None:
                    sess.append(payload)
            else:
                pre_recv += 1


def reaper_thread():
    """周期回收空闲会话映射/历史，并打印上行坏包/丢包累计计数。"""
    while True:
        time.sleep(REAP_INTERVAL)
        now = _now()
        expired = []
        with diag_lock:
            for s, ts in list(session_last_active.items()):
                if now - ts > IDLE_SESSION_TTL:
                    expired.append(s)
        for s in expired:
            devices.pop(s, None)
            llm.clear_history(s)
            session_last_active.pop(s, None)
            log(f"[REAP] 空闲会话超时回收 sid={s}")
        with diag_lock:
            bad, gap = bad_pkt_count, gap_lost_count
        if bad or gap:
            log(f"[DIAG] 累计坏包={bad} 丢包={gap}")


# ---------- MQTT ----------
def on_connect(client, userdata, flags, rc, properties=None):
    log(f"[BACKEND] connect rc={rc}")
    client.subscribe(PUB_TOPIC, qos=0)
    log(f"[BACKEND] subscribed {PUB_TOPIC}")


def on_message(client, userdata, msg):
    try:
        m = json.loads(msg.payload.decode("utf-8"))
    except Exception as e:
        log(f"[UP] parse fail: {e} raw={msg.payload!r}")
        return
    try:
        _dispatch_message(client, msg, m)
    except Exception as e:
        log(f"[UP] 回调处理异常: {e} type={m.get('type')}")


def _dispatch_message(client, msg, m):
    global recording, last_did, pre_recv, first_up_seq, last_up_seq, active_downlink_gen
    global sauc_session
    t_msg = _now()
    t = m.get("type", "?")
    sid = m.get("session_id")
    if sid:
        session_last_active[sid] = t_msg

    if DEBUG_MSG:
        log(f"[UP] topic={msg.topic} payload={m}")

    if t == "hello":
        did = m.get("client_id") or m.get("mac") or m.get("device_id") or "?"
        last_did = did
        sid = uuid.uuid4().hex[:24]
        devices[sid] = did
        llm.clear_history(sid)
        reply = {
            "type": "hello", "session_id": sid, "transport": "udp",
            "udp": {"server": LAN_IP, "port": UDP_UP_PORT},
            "audio_params": {"format": "pcm", "sample_rate": SAMPLE_RATE,
                             "channels": 1, "frame_duration": 30},
        }
        client.publish(SUB_PREFIX + did, json.dumps(reply, ensure_ascii=False), qos=0)
        log(f"[UP] hello   device={did} session={sid} 握手回包已发")
        publish_mcp_initialize(client, did, sid)

    elif t == "mcp":
        did = resolve_did(m, sid)
        payload = m.get("payload") or {}
        req_id = payload.get("id")
        if "error" in payload:
            err = payload["error"] or {}
            log(f"[UP] mcp error id={req_id} code={err.get('code')} "
                f"message={err.get('message')}")
            speak_tool_result(client, False, err.get("message", ""))
        elif "result" in payload:
            res = payload["result"] or {}
            req_id = payload.get("id")
            if "tools" in res:                                  # tools/list 响应
                board_specs.clear()
                for t in res.get("tools", []):
                    board_specs[t.get("name")] = {
                        "description": t.get("description", ""),
                        "inputSchema": t.get("inputSchema") or {},
                    }
                log(f"[UP] mcp tools/list id={req_id} 板端工具={list(board_specs)}")
            elif "serverInfo" in res or "protocolVersion" in res:  # initialize 响应
                log(f"[UP] mcp initialize id={req_id} serverInfo={res.get('serverInfo')} "
                    f"protocol={res.get('protocolVersion')}")
                publish_mcp_tools_list(client, did, sid)
            else:                                               # tools/call 响应
                content = res.get("content") or []
                text = content[0].get("text", "") if content else ""
                log(f"[UP] mcp result id={req_id} isError={res.get('isError')} text={text}")
                speak_tool_result(client, not res.get("isError", False), text)
        else:
            log(f"[UP] mcp device={did} payload={payload}")

    elif t == "listen":
        did = resolve_did(m, sid)
        if did == "?":
            log(f"[UP] 设备映射未命中，devices={devices} last_did={last_did}")
        state = m.get("state")
        log(f"[UP] listen  device={did} session={sid} state={state} mode={m.get('mode')}")

        if state == "start":
            with buf_lock:
                pcm_buf.clear()
            with pending_tool_lock:
                pending_tool.update(did=None, sid=None, tool_name=None,
                                    messages=None, tool_call_id=None, arguments=None)
            # 建 realtime 会话；建连失败本轮降级 AUC 标准版
            if USE_SAUC:
                sess = None
                try:
                    sess = SaucRealtime(uid=did)
                    sess.start()
                    log("[ASR] realtime 会话已建立")
                except Exception as e:
                    log(f"[ASR] realtime 建连失败，本轮降级 AUC: {e}")
                    sess = None
                with sauc_lock:
                    sauc_session = sess
            pre_recv = 0
            first_up_seq = None
            last_up_seq = 0xFFFFFFFF
            recording = True
            seg["t_listen_start"] = t_msg

        elif state == "stop":
            recording = False
            seg["t_stop"] = t_msg
            log(f"[UP] listen stop 未录音期间被挡包数={pre_recv} 首包seq={first_up_seq}")

            t_save0 = _now()
            fname = save_wav()
            t_save1 = _now()
            if not fname:
                reply_downlink(client, did, sid, "没听清，请再说一遍")
                return
            log(f"[SAVE] 落盘耗时={ms(t_save0, t_save1)}")

            # ASR + 首轮 LLM 挪独立线程，回调立即返回，避免阻塞 paho 收包
            with sauc_lock:
                sess = sauc_session
                sauc_session = None
            threading.Thread(target=_stt_llm_worker,
                             args=(client, did, sid, fname, seg.get("t_stop"), sess),
                             daemon=True).start()

    elif t == "abort":
        did = resolve_did(m, sid)
        with downlink_lock:
            active_downlink_gen += 1
            abort_event.set()
        with sauc_lock:
            sess = sauc_session
            sauc_session = None
        if sess:
            try:
                sess.close()
            except Exception:
                pass
        log(f"[UP] abort   device={did} session={sid} reason={m.get('reason')} 打断当前播报")

    elif t == "goodbye":
        did = resolve_did(m, sid)
        with sauc_lock:
            sess = sauc_session
            sauc_session = None
        if sess:
            try:
                sess.close()
            except Exception:
                pass
        log(f"[UP] goodbye device={did} session={sid}")
        devices.pop(sid, None)
        llm.clear_history(sid)
        session_last_active.pop(sid, None)

    else:
        did = resolve_did(m, sid)
        log(f"[UP] {t} device={did} session={sid} payload={m}")


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="full-loop-backend")
client.on_connect = on_connect
client.on_message = on_message
log("[BACKEND] connecting broker ...")
client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
client.loop_start()

threading.Thread(target=udp_recv_thread, daemon=True).start()
threading.Thread(target=reaper_thread, daemon=True).start()

log(f"[BACKEND] full-loop listening ... mode={DOWNLINK_MODE} down={BOARD_IP or '(待上行包回填)'}:{UDP_DOWN_PORT}")
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    client.loop_stop()
    client.disconnect()
    log("[BACKEND] stopped")
