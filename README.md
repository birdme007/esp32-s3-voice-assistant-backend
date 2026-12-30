# esp32-s3-voice-assistant-backend

一套跑在 PC（Python）上的自研语音助手后端：对接 ESP32-S3 板端，完成
**MQTT 信令 + UDP 全双工音频 + 流式 ASR + LLM 工具决策 + 在线 TTS 下行**的闭环；报文格式参考公开的小智 ESP32 语音助手方案。

板端通过 MQTT 上报会话与指令，PC 后端负责语音识别、大模型对话、工具（MCP）调度和语音合成，
再经 UDP 把 PCM 音频下发给板子播放。

> 本仓库只包含后端 Python 服务；板端固件另见对应 ESP-IDF 工程。

---

## 一、功能特性

- **全双工音频链路**：UDP 收板端上行 PCM（8080），UDP 下发合成语音（8081），自定义 16 字节包头。
- **流式 ASR 优先**：火山引擎 Realtime 流式识别（SAUC 2.0），建连/识别失败自动降级录音文件识别标准版（AUC）兜底。
- **大模型工具决策**：DeepSeek 带 function-calling，按板端 `tools/list` 动态组装工具声明，支持灯控、音量、时间、日期、温度等工具。
- **MCP 工具协议**：`initialize → tools/list → tools/call` JSON-RPC 链路；板端回包后按成败拼话术，结构化结果可回喂 LLM 二次组织语言。
- **流式 TTS + 断流兜底**：edge-tts 边合成边组帧下发；流式中途断流自动回退整段合成，保证不断哑巴。
- **播报打断（barge-in）**：收到 `abort` 立即中断正在跑的下行，代次号隔离新旧两段播报，避免新旧语音混播。
- **健壮性**：MQTT 回调整体兜底不崩线程；LLM 调用退避重试；空闲会话自动回收；上行坏包/丢包计数诊断；录音滚动清理。
- **人设外置**：助手性格、口吻写在 `human.md`，启动时加载；工具调用等硬约束保留在代码中。

---

## 二、链路流程

```
板端                          后端 (本服务)                         外部服务
 │  hello 握手                 │                                    │
 │ ─────────────────────────▶  │ 回 session_id + UDP 地址/音频参数    │
 │                              │  MCP initialize → tools/list 回填    │
 │  listen start               │                                    │
 │ ─────────────────────────▶  │ 建 Realtime ASR 会话                 │
 │  UDP PCM (8080) ──────────▶ │ 落盘缓冲 + 喂实时识别                 │
 │  listen stop                │                                    │
 │ ─────────────────────────▶  │ 落盘 WAV → 独立线程:                  │
 │                              │   ASR(实时优先/AUC兜底) → LLM 工具决策 │
 │                              │  ├─ tool_calls: MCP tools/call ─────▶ 板端
 │                              │  └─ 板端回 result → 拼话术/回喂二轮    │
 │ ◀────────────────────────── │  edge-tts 合成 → UDP PCM (8081)       │
 │  abort / goodbye             │ 清理会话与 ASR 连接                   │
```

一轮对话的处理步骤：

1. **握手**：板端发 `hello`，后端生成 `session_id`，回包携带 UDP 上行端口、音频参数；随后发起 MCP `initialize`、`tools/list`，回填板端实际注册的工具清单。
2. **录音**：`listen start` 时建立 Realtime ASR 会话；UDP 上行 PCM 同时写入落盘缓冲和实时识别会话。
3. **识别 + 决策**：`listen stop` 后落盘 WAV，起独立线程跑 ASR → LLM。ASR 先用实时会话，失败再用 AUC 标准版。
4. **工具/回复**：
   - LLM 返回工具调用 → 后端按映射转成 MCP 三段式工具名，`tools/call` 下发板端；板端回 `result` 后按成败拼话术，结构化结果回喂 LLM 二轮生成。
   - LLM 返回纯文本 → 直接进入 TTS 下行。
5. **TTS 下行**：流式优先（首批 PCM 到即组帧）；流式故障回退整段合成；下行可被 `abort` 中断。
6. **收尾**：`goodbye` / `abort` 清理会话映射、对话历史和 ASR 连接；后台线程周期回收超时空闲会话。

---

## 三、目录与文件说明

### 主链路程序

| 文件 | 作用 |
|---|---|
| `backend_full_loop.py` | 主程序：MQTT 收发、UDP 上行/下行、会话调度、工具分发、下行 worker、资源回收与诊断。 |
| `llm.py` | DeepSeek 对话封装：纯文本对话、带工具决策、工具结果回喂二轮；人设加载与历史管理。 |
| `asr_sauc.py` | 火山 Realtime 流式识别（SAUC 2.0，WebSocket），一轮一会话的同步封装。 |
| `asr_volc.py` | 火山录音文件识别标准版（AUC，HTTP submit/query 轮询），兜底。 |
| `tts_edge.py` | edge-tts 在线合成：整段 `synthesize()` 与流式 `stream_pcm_chunks()`，输出 16k/单声道/s16 PCM。 |
| `human.md` | 助手人设（身份、性格、口吻、禁忌），启动时读入；改人设后需重启后端。 |
| `start_backend.bat` | Windows 启动脚本（含环境变量注册表兜底读取）。 |

### 探针 / 工具脚本（非主链路）

| 文件 | 作用 |
|---|---|
| `probe_asr_auth.py` | 探测火山 ASR 各资源 ID 是否授权。 |
| `probe_sauc.py` | SAUC 实时识别离线探针。 |
| `tts_timing_probe.py` / `tts_stream_probe.py` | TTS 各阶段耗时打点探针。 |
| `udp_down_test.py` | 绕过 MQTT，直连 UDP 压板端下行播放链路。 |
| `asr_test.py` | 离线 WAV 识别自测。 |
| `analyze_upload.py` / `analyze_wake.py` / `normalize_trim.py` / `gen_edge_voice.py` / `wav_to_c.py` | 音频分析、裁剪、提示音生成与转 C 数组等辅助工具。 |

> `uploads/` 为运行时录音落盘目录，内容是临时产物，不纳入版本管理；历史改动快照与 Python 缓存也不进仓库。

---

## 四、环境依赖与安装

### Python 版本

- Python 3.10+（实测 3.12，Windows）。

### 第三方组件

```bash
pip install -r requirements.txt
```

`requirements.txt` 内容：

| 包 | 用途 |
|---|---|
| `paho-mqtt` | MQTT 客户端（信令收发）。 |
| `websockets` | Realtime 流式 ASR WebSocket 连接。 |
| `edge-tts` | 微软在线神经语音合成（TTS）。 |
| `imageio-ffmpeg` | 自带 ffmpeg 二进制，edge-tts 输出 mp3 → PCM 转码。 |
| `cnlunar` | 本地计算节气、农历法定节日（日期/节日话术）。 |

> 标准库使用：`json / os / socket / struct / threading / time / uuid / wave / asyncio / base64 / queue / urllib` 等，无需额外安装。

### 外部中间件

- **MQTT Broker**：本地 Mosquitto（或任意兼容 MQTT 3.1.1 的 broker），默认端口 `1883`。
- 后端与板端、broker 需在同一可达网络；防火墙放行 `1883 / 8080 / 8081`。

---

## 五、需要申请的 API Key / 服务

| 服务 | 用途 | 申请 / 开通 | 环境变量 |
|---|---|---|---|
| 火山引擎语音识别 | 上行语音转文字（实时流式 + 标准版兜底） | 火山控制台开通语音识别，获取 API Key；开通录音文件识别标准版（`volc.seedasr.auc`）与实时流式（`seed-asr-realtime-2.0`）资源 | `ASR_API_KEY` |
| DeepSeek | 大模型对话 + function-calling | DeepSeek 开放平台申请 API Key | `DEEPSEEK_API_KEY` |
| edge-tts | 在线 TTS 合成 | 无需 Key，需服务器能访问外网（微软神经语音服务） | — |
| MQTT Broker | 信令中转 | 本地部署 Mosquitto 或使用自建 broker | — |

> 两套火山 ASR 资源复用同一个 `ASR_API_KEY`。代码中不硬编码任何 Key，全部从环境变量读取。

---

## 六、环境变量配置

### Windows（当前启动脚本方式）

`start_backend.bat` 会先读系统环境变量；未设置时兜底从注册表 `HKCU\Environment` 读取。

手动设置当前用户环境变量（PowerShell，永久生效后重开终端）：

```powershell
[Environment]::SetEnvironmentVariable("ASR_API_KEY", "<你的火山 ASR Key>", "User")
[Environment]::SetEnvironmentVariable("DEEPSEEK_API_KEY", "<你的 DeepSeek Key>", "User")
```

或当前终端临时设置：

```powershell
$env:ASR_API_KEY = "<你的火山 ASR Key>"
$env:DEEPSEEK_API_KEY = "<你的 DeepSeek Key>"
```

### Linux / macOS

```bash
export ASR_API_KEY="<你的火山 ASR Key>"
export DEEPSEEK_API_KEY="<你的 DeepSeek Key>"
```

### 校验是否读到 Key

- 后端启动后调用 ASR / LLM 时，日志若出现 `调用失败` / 未配置凭证，先检查环境变量是否在当前终端生效。
- 凭证只从环境变量读取，请勿提交真实 Key 到仓库。

---

## 七、主要配置项

集中在 `backend_full_loop.py` 顶部与各模块常量区，按实际环境修改：

| 配置 | 位置 | 说明 |
|---|---|---|
| `BROKER_HOST` / `BROKER_PORT` | `backend_full_loop.py` | MQTT Broker 地址与端口。 |
| `UDP_UP_PORT` / `UDP_DOWN_PORT` | `backend_full_loop.py` | 后端上行监听 8080；板端下行接收 8081。 |
| `SAVE_DIR` | `backend_full_loop.py` | 上行录音 WAV 落盘目录。 |
| `REPLY_WAV` | `backend_full_loop.py` | TTS 失败兜底播放的离线 WAV（16k/单声道/16bit）。 |
| `DOWNLINK_MODE` | `backend_full_loop.py` | 下行模式：`tts`（在线合成语音）/ `text`（仅文本）/ `audio`（固定 WAV）。 |
| `SAMPLE_RATE` / `FRAME_GROUPS` | `backend_full_loop.py` | 采样率 16000；每帧 640 样本（40ms，1280 字节 PCM）。 |
| 模型名 / 端点 | `llm.py` | `MODEL`、`BASE_URL`，默认 DeepSeek `deepseek-flash`。 |
| TTS 音色 / 语速 | `tts_edge.py` | `VOICE`（默认女声 `zh-CN-XiaoxiaoNeural`）、`RATE`。 |
| ASR 资源 / 端点 | `asr_volc.py` / `asr_sauc.py` | 资源 ID、WS/HTTP 地址。 |

---

## 八、运行步骤

1. 安装依赖：`pip install -r requirements.txt`。
2. 启动 MQTT Broker（Mosquitto），确认地址端口与防火墙放行。
3. 配置好 `ASR_API_KEY`、`DEEPSEEK_API_KEY` 环境变量。
4. 启动后端：

   ```bash
   # Windows
   start_backend.bat
   # 或直接
   python backend_full_loop.py
   ```

5. 板端上电连接同一网络，发起唤醒/对话；后端控制台按 `[HH:MM:SS.mmm] [标签] 消息` 格式打印全链路耗时与诊断信息。

---

## 九、通信协议细节

### MQTT Topic

- 后端订阅：`device-server`（板端上行汇总）。
- 后端下发：`devices/p2p/<device_id>`（点对点）。
- 上行报文类型：`hello / listen / abort / goodbye / mcp`。

### UDP 音频包格式

自定义 16 字节包头，**多字节字段均为大端（big-endian）**，其后紧跟 PCM 载荷：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 2 | 魔数 | `0x01 0x00` |
| 2 | 2 | `len` | 载荷字节数（大端 16 位） |
| 4 | 4 | `ssrc` | 同步源标识（大端 32 位） |
| 8 | 4 | `ts` | 时间戳（大端 32 位） |
| 12 | 4 | `seq` | 序号（大端 32 位） |
| 16 | — | PCM 载荷 | 16kHz / 单声道 / 16bit LE |

- 上行：后端解析包头校验长度与序号，序号缺口累计为丢包；丢包不补零、不插静音。
- 下行：后端由最近一个上行包的对端地址动态回填板端 IP，不写死；板子 DHCP 换地址可自动跟上。

### 工具映射（LLM 下划线名 ↔ MCP 三段式名）

| LLM 工具名 | MCP 工具名 | 说明 |
|---|---|---|
| `light_set_rgb` | `self.light.set_rgb` | 设置彩灯 RGB 颜色。 |
| `light_off` | `self.light.off` | 关闭彩灯。 |
| `get_time` | `self.device.get_time` | 查询当前时刻。 |
| `get_date` | `self.device.get_date` | 查询日期/星期/节气/节日（后端本地计算）。 |
| `get_temperature` | `self.device.get_temperature` | 查询环境温度（结果回喂 LLM 二轮生成）。 |
| `set_volume` | `self.audio.set_volume` | 设置播报音量。 |

工具声明按板端 `tools/list` 实际注册结果动态组装；板端未注册的工具不下发；清单为空时使用内置兜底清单。

---

## 十、设计细节

- **回调不阻塞**：ASR、LLM、工具结果播报、TTS 下行均放到独立守护线程，paho `on_message` 只做分发，避免单条报文阻塞收包线程。
- **回调兜底**：`on_message` 主体整体 `try/except`，单条报文异常只打日志，不打崩收包线程。
- **LLM 重试**：5xx / 网络 / 超时短退避重试 1 次；4xx 不重试；调用失败返回兜底文案。
- **对话历史**：按 `session_id` 保留最近 5 轮；工具调用中间态不落历史；动作类工具成功后的固定话术也不落历史，避免下一轮被上一轮口头承诺带偏。
- **资源回收**：后台线程周期清理超时空闲会话（映射 + 历史）；上行录音只保留最近 N 个；坏包 / 序号缺口累计计数并周期打印。
- **日期话术**：日期、星期、节气、法定节日由后端 `cnlunar` 本地计算，不回板端取数。
- **人设与规则分离**：`human.md` 只放身份/性格/口吻；工具必须调用、格式禁忌等硬约束留在代码 `RULE_SYSTEM`，避免人设文件被改坏影响工具调用。
- **断流兜底**：流式 TTS 中途 edge / ffmpeg 异常，不补 stop、不中断流程，落到整段合成路径重发；主动打断不回退。

---

## 十一、注意事项与已知限制

- **网络**：edge-tts 需外网；偶发 1006 / 接收超时由"断流回退整段"兜底，代价是首包延迟变大。
- **多设备**：当前会话映射 miss 时兜底使用最近握手设备，面向单设备场景；多板同时在线需扩展 session → device 映射与下行 topic 选择。
- **板端对接**：板端需按上述 16 字节包头、大端序、16k/单声道/16bit PCM 规格组包解析。
- **路径**：录音目录、兜底 WAV 路径在代码顶部常量，换机器部署时记得改。
- **环境变量生效**：改完环境变量需重启后端 / 重开终端；`human.md` 改完同样需要重启后端（启动时读一次）。
- **ASR 降级**：实时会话建连失败本轮自动降级 AUC 标准版；若两套资源均未开通，识别会返回占位文案。
- **探针脚本**：`probe_*`、`*_probe.py`、`udp_down_test.py` 为调试工具，不参与线上主链路。

---

## 十二、License

待定（开源发布时补充）。
