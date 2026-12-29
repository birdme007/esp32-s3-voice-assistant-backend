# -*- coding: utf-8 -*-
"""
DeepSeek 对话模块（OpenAI 兼容 HTTP 接口）。
chat(user_text) -> 回复字符串；未配置凭证或调用失败返回 None。
API key 走环境变量 DEEPSEEK_API_KEY，不在代码里硬编码。
"""
import json
import os
import time
import urllib.error
import urllib.request


def _now():
    return time.time()


def _ts(ts):
    return f"{time.strftime('%H:%M:%S', time.localtime(ts))}.{int((ts % 1) * 1000):03d}"


def log(msg):
    print(f"[{_ts(_now())}] {msg}", flush=True)

# ============ 配置 ============
API_KEY = os.environ.get("DEEPSEEK_API_KEY", "")
BASE_URL = "https://api.deepseek.com/chat/completions"
MODEL = "deepseek-flash"
TIMEOUT = 20
# ==============================

# 人设文件：身份/性格/口吻外置到 human.md；进程启动时读一次并缓存，改人设后需重启后端生效
PERSONA_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "human.md")
_FALLBACK_PERSONA = "你是一个贴心的语音助手。"

# 链路/格式硬约束：操作类、日期类必须调工具，回答简短适合 TTS；不随人设文件改动
RULE_SYSTEM = (
    "请用口语化的中文回答，不要使用列表、表情符号或括号注释。"
    "凡是涉及日期、星期、日子、节气、节日的问题，必须调用日期工具，不要自己推算日期或星期。"
    "凡是控制板载设备的指令，包括开灯、关灯、改变灯光颜色、调节音量等，必须调用对应的工具完成操作，"
    "不能只用口头语言答应；只有查询时间、日期、温度等查询类问题和普通闲聊，才直接用文字回答。"
)


def _load_persona():
    """读取 human.md 人设段；文件缺失/为空时返回兜底人设。"""
    try:
        with open(PERSONA_FILE, "r", encoding="utf-8") as f:
            text = f.read().strip()
        return text or _FALLBACK_PERSONA
    except OSError:
        return _FALLBACK_PERSONA


_PERSONA_CACHE = _load_persona()  # 启动时读一次，之后不再访问文件


def _build_system():
    """人设 + 链路规则，拼成完整 system 提示。"""
    return _PERSONA_CACHE + "\n" + RULE_SYSTEM

# 多轮上下文：按会话保留最近 N 轮（每轮 user+assistant 两条），别累积太多
MAX_HISTORY_TURNS = 5
_history = {}   # sid -> [ {"role": "user"/"assistant", "content": str}, ... ]


def clear_history(sid):
    """新握手 / 会话切换时清空该会话历史。"""
    if sid:
        _history.pop(sid, None)


def get_history(sid):
    """返回该会话历史消息副本（不含 system，system 每次前置）。"""
    return list(_history.get(sid, []))


def record_turn(sid, user_text, assistant_text):
    """落库一轮干净的 user/assistant 文本对；工具轮的中间 tool_calls/tool 不进历史。"""
    if not sid or not user_text or not assistant_text:
        return
    h = _history.setdefault(sid, [])
    h.append({"role": "user", "content": user_text})
    h.append({"role": "assistant", "content": assistant_text})
    keep = MAX_HISTORY_TURNS * 2
    if len(h) > keep:
        del h[:len(h) - keep]


def configured() -> bool:
    return bool(API_KEY)


def _post_json(payload, retries=1):
    """POST 到 DeepSeek；4xx 不重试，5xx/网络/超时短退避重试 retries 次。
    成功返回响应 dict，失败返回 None。"""
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {API_KEY}",
    }
    data = json.dumps(payload).encode("utf-8")
    last_err = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(
            BASE_URL, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (400, 401, 403, 404):  # 请求/鉴权类错误重试无意义
                break
            time.sleep(0.4 * (attempt + 1))
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
            last_err = e
            time.sleep(0.4 * (attempt + 1))
    log(f"[LLM] 调用失败: {last_err}")
    return None


def chat(user_text: str, system: str = None, sid: str = None) -> str:
    """把用户文本发给 DeepSeek，返回回复内容；失败返回 None。"""
    if not configured() or not user_text or not user_text.strip():
        return None
    if not system:
        system = _build_system()

    messages = []
    if system:
        messages.append({"role": "system", "content": system})
    messages.extend(get_history(sid))
    messages.append({"role": "user", "content": user_text})

    payload = {
        "model": MODEL,
        "messages": messages,
        "temperature": 0.2,
        "stream": False,
    }
    body = _post_json(payload)
    if not body:
        return None
    try:
        return body["choices"][0]["message"]["content"].strip()
    except (KeyError, IndexError, ValueError) as e:
        log(f"[LLM] 响应解析失败: {e}")
        return None


# ============ 板端工具清单（裁剪版，后端写死） ============
# function.name 走 OpenAI 兼容命名（下划线）；下发 MCP 时再映射成小智风格
LIGHT_TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "light_set_rgb",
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
    },
    {
        "type": "function",
        "function": {
            "name": "light_off",
            "description": "关闭板载彩灯。当用户要求关灯、熄灯、关掉灯、灭灯时调用。",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_time",
            "description": "查询当前时刻几点几分。当用户问现在几点、几点几分、什么时刻时调用。",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_date",
            "description": "查询某一天的日期、星期几，以及当天的节气或法定节日。当用户问今天/明天/后天/大后天/昨天几号、星期几、什么日子、什么节气、什么节日时调用；用 days 表示相对今天的偏移天数（今天0、明天1、后天2、大后天3、昨天-1）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "description": "相对今天的天数偏移：0=今天，1=明天，2=后天，3=大后天，-1=昨天，缺省0"},
                },
                "required": [],
            },
        },
    },
]


def chat_with_tools(user_text: str, tools=None, system: str = None, sid: str = None):
    """带板端工具声明的对话。
    tools: 后端按板端 tools/list 动态组装的工具声明；None/空时用内置全量兜底。
    sid: 会话 id，用于拼接最近多轮历史。
    返回:
      {"type": "text", "content": str}                     纯文本回复
      {"type": "tool", "tool_name": str, "arguments": dict}  工具调用
      None                                                 调用失败/无回复
    """
    if not configured() or not user_text or not user_text.strip():
        return None
    if not system:
        system = _build_system()

    tool_list = tools if tools else LIGHT_TOOLS
    tool_name_set = {t["function"]["name"] for t in tool_list}

    messages = []
    if system:
        messages.append({"role": "system", "content": system})
    messages.extend(get_history(sid))
    messages.append({"role": "user", "content": user_text})

    payload = {
        "model": MODEL,
        "messages": messages,
        "temperature": 0.2,
        "stream": False,
        "tools": tool_list,
        "thinking": {"type": "disabled"},   # 非思考模式，tool_calls 结构稳定
    }
    body = _post_json(payload)
    if not body:
        return None
    try:
        msg = body["choices"][0]["message"]
    except (KeyError, IndexError, ValueError) as e:
        log(f"[LLM] 响应解析失败: {e}")
        return None

    tool_calls = msg.get("tool_calls") or []
    if tool_calls:
        tc = tool_calls[0]
        fn = tc.get("function", {})
        tool_name = fn.get("name")
        tool_call_id = tc.get("id")
        if tool_name not in tool_name_set:
            log(f"[LLM] 未知工具名: {tool_name}")
            return {"type": "text", "content": (msg.get("content") or "").strip() or "我没听清"}
        raw_args = fn.get("arguments")
        if isinstance(raw_args, str):
            try:
                args = json.loads(raw_args) if raw_args.strip() else {}
            except ValueError:
                args = {}
        elif isinstance(raw_args, dict):
            args = raw_args
        else:
            args = {}
        return {"type": "tool", "tool_name": tool_name, "arguments": args,
                "tool_call_id": tool_call_id, "messages": messages}

    content = (msg.get("content") or "").strip()
    return {"type": "text", "content": content or "我没听清"}


def chat_with_tool_result(messages, tool_name, tool_call_id, arguments, tool_content):
    """第二轮：把工具结果作为 role=tool 回填，让 LLM 基于结果组织自然回复。

    messages: 第一轮的完整消息列表（system + user），内部拷贝一份再追加，不污染原列表。
    tool_name / tool_call_id / arguments: 第一轮 tool_call 的对应字段。
    tool_content: 板端工具返回的结果文本（原始数值/JSON 均可）。
    返回 LLM 生成的文本；失败返回 None。
    """
    if not configured():
        return None

    msgs = list(messages) if messages else []
    args_str = json.dumps(arguments or {}, ensure_ascii=False)
    msgs.append({
        "role": "assistant",
        "content": None,
        "tool_calls": [{
            "id": tool_call_id,
            "type": "function",
            "function": {"name": tool_name, "arguments": args_str},
        }],
    })
    msgs.append({
        "role": "tool",
        "tool_call_id": tool_call_id,
        "content": tool_content if tool_content is not None else "",
    })

    payload = {
        "model": MODEL,
        "messages": msgs,
        "temperature": 0.2,
        "stream": False,
        "thinking": {"type": "disabled"},
    }
    body = _post_json(payload)
    if not body:
        return None
    try:
        msg = body["choices"][0]["message"]
    except (KeyError, IndexError, ValueError) as e:
        log(f"[LLM] 响应解析失败: {e}")
        return None

    # 第二轮不再下发 tools，正常应直接给文本；万一又返回 tool_calls，取 content 兜底
    content = (msg.get("content") or "").strip()
    return content or None
