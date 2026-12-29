# -*- coding: utf-8 -*-
"""火山引擎 Realtime 流式语音识别（SAUC 2.0，JSON 文本 WebSocket）。

同步封装：内部独立 asyncio 循环线程，供后端 paho / 线程化流程同步调用。
一轮对话一个会话：start() -> append()* -> finish() -> close()。

鉴权复用 ASR_API_KEY；模型 seed-asr-realtime-2.0，PCM16LE 单声道 16k。
协议流程：connect -> session.create(等 session.created) ->
input_audio_buffer.append* -> session.close -> 等 completed / session.closed。
"""
import asyncio
import base64
import json
import os
import queue
import threading
import uuid

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

API_KEY = os.environ.get("ASR_API_KEY", "")
WS_URL = "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime"
MODEL = "seed-asr-realtime-2.0"
SAMPLE_RATE = 16000

_EVT_PARTIAL = "conversation.item.input_audio_transcription.partial"
_EVT_COMPLETED = "conversation.item.input_audio_transcription.completed"


class SaucError(Exception):
    """realtime 建连 / 识别 / 收尾阶段的错误。"""


class SaucRealtime:
    """一轮一会话的 realtime 识别会话。所有方法均可从同步线程调用。"""

    def __init__(self, uid: str = "pc-backend"):
        self.uid = uid
        self._loop = None
        self._thread = None
        self._ws = None
        self._send_q: "queue.Queue" = queue.Queue()
        self._created = threading.Event()
        self._done = threading.Event()
        self._result = ""
        self._error = None
        self._closed = False

    # ---------- 同步对外接口 ----------

    def start(self):
        """建连并完成 session.create 握手；失败抛 SaucError。"""
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        if not self._created.wait(timeout=15) or self._error:
            self.close()
            raise SaucError(f"realtime 建连失败: {self._error or '等待 session.created 超时'}")
        return True

    def append(self, pcm: bytes):
        """上行 PCM 入队，异步协程消费推送。"""
        if pcm:
            self._send_q.put(pcm)

    def finish(self, timeout: float = 5.0) -> str:
        """发 session.close，阻塞等定稿文本；失败/超时抛 SaucError。"""
        self._send_q.put(None)  # 哨兵：通知发送协程收尾并发 close
        if not self._done.wait(timeout=timeout):
            raise SaucError("等待识别定稿超时")
        if self._error:
            raise SaucError(str(self._error))
        return self._result

    def close(self):
        """取消会话、关闭 WS、退出循环线程。"""
        self._closed = True
        try:
            if self._loop and self._loop.is_running():
                self._loop.call_soon_threadsafe(self._stop_tasks)
        except Exception:
            pass
        if self._thread:
            self._thread.join(timeout=3)

    # ---------- 内部实现 ----------

    def _run_loop(self):
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._session())
        except asyncio.CancelledError:
            pass  # close() 主动取消，属正常收尾
        except Exception as e:  # 建连 / 收发异常统一兜底
            self._fail(e)
        finally:
            try:
                self._loop.close()
            except Exception:
                pass

    def _stop_tasks(self):
        for task in asyncio.all_tasks(self._loop):
            task.cancel()

    def _fail(self, err):
        self._error = err if isinstance(err, SaucError) else SaucError(str(err))
        self._created.set()
        self._done.set()

    async def _session(self):
        headers = {"X-Api-Key": API_KEY}
        async with connect(
            WS_URL,
            additional_headers=headers,
            open_timeout=15,
            ping_interval=20,
            ping_timeout=20,
            max_size=16 * 1024 * 1024,
        ) as ws:
            self._ws = ws
            await self._send({"type": "session.create", **self._create_config()})

            recv_task = asyncio.create_task(self._recv(ws))
            send_task = asyncio.create_task(self._send_audio(ws))
            try:
                # 发送协程结束（音频 + session.close 已发）后，继续等待接收任务
                # 收齐 completed 定稿并收到 session.closed 再退出，不能先取消接收任务。
                await send_task
                await recv_task
            finally:
                for task in (recv_task, send_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(recv_task, send_task, return_exceptions=True)

    def _create_config(self):
        return {
            "session": {
                "id": str(uuid.uuid4()),
                "type": "transcription",
                "audio": {
                    "input": {
                        "format": {"type": "pcm", "rate": SAMPLE_RATE},
                        "transcription": {"model": MODEL, "delay": "high"},
                        "turn_detection": {
                            "type": "server_vad",
                            "silence_duration_ms": 800,
                        },
                    }
                },
            },
            "extension": {"request": {}},
        }

    async def _send_audio(self, ws):
        while True:
            pcm = await self._loop.run_in_executor(None, self._send_q.get)
            if pcm is None:  # 收尾哨兵
                await self._send({"type": "session.close"})
                return
            await self._send({
                "type": "input_audio_buffer.append",
                "audio": base64.b64encode(pcm).decode("ascii"),
            })

    async def _recv(self, ws):
        try:
            async for raw in ws:
                event = json.loads(raw)
                kind = event.get("type")
                if kind == "session.created":
                    self._created.set()
                elif kind == _EVT_PARTIAL:
                    pass  # 临时快照，定稿前不采用
                elif kind == _EVT_COMPLETED:
                    seg = event.get("transcript") or ""
                    self._result = (self._result + seg) if self._result else seg
                elif kind == "session.failed":
                    self._fail(SaucError(json.dumps(event.get("error", {}),
                                                     ensure_ascii=False)))
                    return
                elif kind == "session.closed":
                    self._done.set()
                    return
                elif kind == "error":
                    self._fail(SaucError(json.dumps(event.get("error", event),
                                                    ensure_ascii=False)))
                    return
        except ConnectionClosed as e:
            if not self._done.is_set():
                self._fail(SaucError(f"WebSocket 已关闭: {e}"))

    async def _send(self, payload: dict):
        packet = dict(payload, event_id="evt_" + uuid.uuid4().hex)
        await self._ws.send(json.dumps(packet, ensure_ascii=False))
