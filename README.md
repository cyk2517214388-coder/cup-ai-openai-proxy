# 中国石油大学（北京）智能体反向代理服务 (sxw2api)

> 本项目仅用于个人学习、技术研究与自用测试。禁止用于任何违法违规、未授权访问、侵犯他人权益、批量滥用或商业牟利用途。使用本项目产生的一切后果由使用者自行承担；本项目与上游平台、学校及官方无关联。

本项目将中国石油大学（北京）的智能体（石小问 app 3、DeepSeek 内网 app 8）的私有通信接口封装为兼容常用 OpenAI 接口格式的 RESTful API 服务。

石小问 app 3 游客即可问答；DeepSeek 内网 app 8 需要登录 Cookie（`cookie_vjuid_login`）。支持多轮 `history`、`chat_only_id`、深度搜索参数，流式（SSE）与非流式响应；app 3 的图片 URL 直接透传，app 8 图片输入需显式开启 `SXW_APP8_IMAGES`（真实上游是否识别待联调）。自动剥离上游泄漏的 `<think>...</think>` 推理内容并放进 `reasoning_content`。可通过自定义 OpenAI 接口接入 Chatbox、Cherry Studio、NextChat、LobeChat、OneAPI / New API 等主流客户端；具体可用功能取决于客户端配置和上游能力。

> 本项目是独立的协议适配服务；完整 OpenAI API 的其余部分由客户端/上游承担；兼容模型名指向中国石油大学（北京）的智能体平台；上游内容范围、账户配额及使用规则仍然适用。接口支持范围见下文。

- `GET /v1/models`
- `POST /v1/chat/completions`（流式 SSE / 非流式 JSON）
- `GET /v1/models/{id}`
- `GET /health`
- `GET /metrics`（按模型统计请求、错误、排队与首字耗时；配置密钥后同样鉴权）

---

## 1. 上游逆向结论（实测）

### 1.1 关键接口

| 用途 | 方法与路径 |
|---|---|
| 发起对话 | `POST /site/ai/compose_chat` |
| 新建会话 | `GET /site/voom/get_new_session_id?compose_id=3` |
| 游客标识 | `GET /site/voom/youke_id` |
| 应用列表 | `GET /site/ai/compose_list`（`id=3` 即石小问） |
| 应用详情 | `GET /site/ai/compose_detail?id=3` |
| 流式配置 | `GET /site/ai/compose_chat_conf?compose_id=3` → `{"is_stream":1}` |

`assistant.cup.edu.cn/page` 是 Nuxt 3 SPA，`baseConfig.js` 中：

```js
window.appConfig = {
  routeBasePath: "/page",
  apiBasePath: "",
  cookieKey: "cookie_vjuid_login",
  envWebid: "cup",
  webid: "cup"
}
```

`?app=3` 就是 `compose_id=3`。

### 1.2 对话请求体（浏览器实际发送）

前端 chunk `index.583a8e2f.js` 里构造的字段：

```json
{
  "compose_id": 3,
  "content": "用户本轮问题",
  "history": [
    {"role": "user", "content": "上一轮问题"},
    {"role": "assistant", "content": "上一轮回答"}
  ],
  "chat_only_id": "3<毫秒时间戳><随机串>",
  "client_type": "pc",
  "deep_search": 2,
  "internet_search": 2
}
```

可选字段：`session_id`、`youke_sign`、`model_name`、`temperature`、`max_tokens`、`image_url`、`video_url`、`mcp`、`selected_skills`、`required_files`、`thinking_budget`、`web_search` 等。

注意：

- `chat_only_id` 是前端生成的，格式为 `compose_id + 时间戳 + 随机串`；缺它时带 `session_id` 的请求会返回 `application/json` 且 `d.answer` 为空。
- 带 `session_id` 时，上游有时走 JSON 汇总路径；不带 `session_id`、只带 `history` 也能正常多轮并走 SSE。本代理默认不带 `session_id`，用显式 `history` 传递上下文。
- `history` 中传 `system` 角色会让上游返回空结果，本代理把 system/developer 消息并入当前用户消息（`SYSTEM_MODE=prepend`）。

### 1.3 响应格式

SSE（`text/event-stream`）：

```
data: {"e":0,"m":"操作成功","d":{"type":"0","answer":"你","ext":{"original_stream":"{...}"}}}

data: {"e":1,"m":"操作成功","d":{"type":"0","answer":"","ext":{"original_stream":"{...\"usage\":{...}}"}}}

data: {"e":0,"m":"操作成功","d":{"type":"0","answer":"","ext":{"original_stream":"{\"choices\":[],\"usage\":{...}}"}}}
```

- `d.answer` 是增量文本。
- `e=1` 表示主回答结束；有的版本随后再发一包只带 `usage` 的 `e=0`。
- `ext.original_stream` 里是上游模型原始 OpenAI chunk，模型名实测在 `deepseek-v3` 与 `deepseek-ai/DeepSeek-V4.1-Flash-1017` 之间变化。
- 部分短答/安全路径返回 `application/json`：`{"e":0,"d":{"answer":"...","ext":{"runtime_node_output":[...]}}}`；`d.answer` 有时为空，答案在 `runtime_node_output` 的 `node_key=25` 里。本代理已兼容。

### 1.4 推理内容

上游会把模型思考过程以 `<think>...</think>` 或 `&lt;think&gt;...&lt;/think&gt;` 直接塞进 `d.answer`。本代理用状态机跨 chunk 剥离，正文进 `content`，推理进 `reasoning_content`。

---

## 2. 快速开始

要求 Python 3.9+。

```powershell
cd sxw-openai-proxy
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
python app.py
```

或者直接：

```powershell
.\start.ps1
```

默认监听 `http://127.0.0.1:8787`，API 根地址为 `http://127.0.0.1:8787/v1`。

没有 `.env` 时，默认本机模式可直接跑（不访问 app 8）。配置 `SXW_COOKIE` 或让 `HOST` 绑定非回环地址时，`.env` 必须设置 `PROXY_API_KEY`，否则启动会报错停止。

Docker：

```bash
docker build -t sxw2api .
docker run -d --name sxw2api -p 127.0.0.1:8787:8787 \
  -e PROXY_API_KEY=sk-your-secret \
  sxw2api
```

---

## 3. 调用示例

示例里的 `sk-your-secret` 换成 `.env` 里的 `PROXY_API_KEY`；本机无 Cookie 且密钥为空时可填任意占位。

### 3.1 模型列表

```bash
curl http://127.0.0.1:8787/v1/models \
  -H "Authorization: Bearer sk-your-secret"
```

### 3.2 非流式

```bash
curl http://127.0.0.1:8787/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer sk-your-secret" \
  -d '{
    "model": "shixiaowen",
    "messages": [
      {"role": "user", "content": "中国石油大学（北京）的校训是什么？"}
    ],
    "stream": false
  }'
```

### 3.3 流式

```bash
curl -N http://127.0.0.1:8787/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer sk-your-secret" \
  -d '{
    "model": "shixiaowen",
    "messages": [
      {"role": "user", "content": "介绍一下学校的教务处。"}
    ],
    "stream": true,
    "stream_options": {"include_usage": true}
  }'
```

### 3.4 Python OpenAI SDK

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8787/v1",
    api_key="sk-your-secret",  # 未设置 PROXY_API_KEY 时任意占位值均可
)

for chunk in client.chat.completions.create(
    model="shixiaowen",
    messages=[
        {"role": "system", "content": "回答尽量简短。"},
        {"role": "user", "content": "图书馆怎么预约座位？"},
    ],
    stream=True,
):
    delta = chunk.choices[0].delta
    if delta.content:
        print(delta.content, end="", flush=True)
```

### 3.5 Chatbox / Cherry Studio / NextChat / OneAPI

| 配置项 | 值 |
|---|---|
| Base URL | `http://127.0.0.1:8787/v1` |
| API Key | 设置 `PROXY_API_KEY` 后填该值；本机无 Cookie 且密钥为空时可填任意占位 |
| Model | `shixiaowen` 或 `shixiaowen-deep` |

### 3.6 本地 agent 接入

这个代理只实现 Chat Completions 协议；石小问上游没有 tool/function 调用能力。接本地 agent 有两种用法。

**A. 当主模型（适合校务问答、纯聊天）**

把 agent 的 OpenAI base_url 指向 `http://127.0.0.1:8787/v1`，model 填 `shixiaowen`。如果 agent 每次请求都带 `tools`/`functions`，在 `.env` 里加：

```ini
IGNORE_TOOLS=true
```

默认请求里出现 `tools`/`functions`，或末尾出现 `tool` 消息时，代理返回 400。设置 `IGNORE_TOOLS=true` 后，`tools`/`functions` 字段会被丢弃，末尾工具消息会按带来源标记的纯文本上下文传给上游。agent 仍收不到 `tool_calls`，依赖工具调用的任务会停住；这类 agent 需关闭工具调用，或改用下面的 B 方案。

**B. 当知识库工具（推荐）**

主 agent 用本地通用模型（Qwen / DeepSeek / Llama 等）做规划、写代码、跑命令；把石小问包装成一个只读工具，只回答校园问题：

```python
import httpx

def ask_shixiaowen(question: str) -> str:
    resp = httpx.post(
        "http://127.0.0.1:8787/v1/chat/completions",
        headers={"Authorization": "Bearer sk-your-secret"},
        json={
            "model": "shixiaowen",
            "messages": [{"role": "user", "content": question}],
            "stream": False,
        },
        timeout=120,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"]
```

LangChain：

```python
from langchain_openai import ChatOpenAI

llm = ChatOpenAI(
    base_url="http://127.0.0.1:8787/v1",
    api_key="sk-your-secret",
    model="shixiaowen",
)
```

环境变量方式：

```powershell
$env:OPENAI_BASE_URL="http://127.0.0.1:8787/v1"
$env:OPENAI_API_KEY="sk-your-secret"
$env:OPENAI_MODEL="shixiaowen"
```

代理只提供 `/v1/chat/completions` 和 `/v1/models`，没有 `/v1/responses`、`/v1/embeddings`、`/v1/completions`。走 Responses API 的 agent 需切到 Chat Completions 模式。

---

## 4. 模型

| 模型 ID | compose_id | 说明 |
|---|---|---|
| `shixiaowen` | 3 | 石小问，默认 |
| `石小问` | 3 | 中文模型名，等价 `shixiaowen` |
| `shixiaowen-deep` | 3 | `deep_search=1`，其余相同 |
| `sxw` | 3 | 短别名 |
| `deepseek-v3` | 3 | 兼容别名，上游仍会按自身策略路由模型 |
| `gpt-4o-mini` | 3 | 兼容别名 |
| `xiaotu` | 60 | 同站「小图」（图书馆问答，已实测可用） |
| `deepseek-inner` | 8 | DeepSeek 内网，通用问答，需登录 Cookie；`DeepSeek-V4` |
| `deepseek` / `deepseek-v4` / `ds-inner` | 8 | 同上别名 |
| `app:<id>` / `<id>` | 任意 | 直接指定站内 `compose_id`；`app:8` 自动使用 app 8 表单。`SXW_MODELS` 里 `compose_id=8` 的别名也会继承表单、会话和 Cookie 配置 |

通过 `SXW_MODELS` 可追加：

```json
{"my-agent":{"compose_id":3,"deep":false}}
```

### 4.1 app 8：DeepSeek 内网

`app=8` 是站内默认的通用 DeepSeek 应用，页面标题「DeepSeek 内网」，描述是「基于DeepSeek V3/V4-flash接口的通用问答助手」。它没有知识库，走 `compose_chat` 的 multipart 表单：

- 需要登录 Cookie `cookie_vjuid_login`；游客态会返回 401「请重新登陆」/ 会话接口「暂无权限」。只填这一个 Cookie 就能调用。
- 表单字段：`content`、`compose_id=8`、`auth_tag=本科生`、`deep_search=2`、`model_name=DeepSeek-V4`、`internet_search=2`、`thinking_budget=1000`、`execution_context[agent]=build`、`session_id`、`chat_only_id`，请求提供时的 `temperature` / `max_tokens`，以及 `history[i][role]` / `history[i][content]`；`image_url` 只在 `SXW_APP8_IMAGES=true` 时写入。
- 代理先排队，再 `GET /site/voom/get_new_session_id?compose_id=8`，完成后 `POST /site/voom/session_update` 设 `is_delete=1` 删除会话。成功条件是 HTTP 200 且响应 `e=0`；确认失败时回退 `session_delete`，仍未确认只记录日志。清理在并发名额释放后限时执行，超时由 `SESSION_CLEANUP_TIMEOUT` 控制，避免在用户历史里留下测试会话。
- 可用别名：`deepseek-inner`、`deepseek`、`deepseek-v4`、`ds-inner`；`app:8` 也会自动套用这套表单。
- `.env` 示例（Cookie 值只放本地 `.env`，仓库只留 `.env.example` 占位）：

```ini
PROXY_API_KEY=sk-your-secret
SXW_COOKIE=cookie_vjuid_login=...
SXW_APP8_AUTH_TAG=本科生
SXW_APP8_MODEL_NAME=DeepSeek-V4
SXW_APP8_THINKING_BUDGET=1000
SXW_APP8_INTERNET_SEARCH=2
SXW_APP8_DEEP_SEARCH=2
SXW_APP8_IMAGES=false
```

- `SXW_APP8_INTERNET_SEARCH=1` 可试联网搜索；`thinking_budget` 控制思考预算，调低会更快。登录 Cookie 是短时票据，当前样本约 5 小时到期；过期后 session 返回 HTTP 200、`e=1`、`m=暂无权限`，需要更新 `SXW_COOKIE` 并重启代理。
- app 8 的最终答案在 `content`，思考过程在 `reasoning_content`；代理会剥离 `<think>...</think>`。
- app 8 图片输入需要显式开启 `SXW_APP8_IMAGES=true` 后才会写入 `image_url`；真实上游是否识别仍需联调。默认 `false` 时请求会返回 400 和 `app8_images_unverified`。

---

## 5. 支持的请求参数

| 参数 | 处理 |
|---|---|
| `model` | 省略时用 `DEFAULT_MODEL`；空串或非字符串返回 400 |
| `messages` | 必需；`system/developer/user/assistant/tool`；支持 `content` 字符串或 `[{type:"text"}, {type:"image_url"}]`。末尾 `tool` 消息默认 400，`IGNORE_TOOLS=true` 时降级为带来源标记的纯文本 |
| `stream` | `true` 走 SSE，`false` 走 JSON |
| `stream_options.include_usage` | 流式末尾追加 usage 包；只接受布尔值，字符串 `"false"` 返回 400 |
| `temperature` | 0~2；app 8 表单会带上，上游是否采纳待联调 |
| `max_tokens` / `max_completion_tokens` | 透传为 `max_tokens`；两者同时给出必须相等；app 8 表单会带上 |
| `n` | 只接受整数 1；`true` 返回 400 |
| `tools` / `functions` | 默认 400；`IGNORE_TOOLS=true` 时丢弃；末尾工具消息见 `messages` |
| `response_format` | 仅支持 `{"type":"text"}` |
| `history` | 由 `messages` 自动生成，最多 `HISTORY_LIMIT` 条 |
| 图片 | app 3 的 `image_url` 直接传给上游；app 8 需 `SXW_APP8_IMAGES=true`，真实上游识别待联调 |

上游没有 tokenizer，`usage` 来自上游 `original_stream`；拿不到时省略。

---

## 6. 配置

见 `.env.example`。常用：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SXW_BASE_URL` | `https://assistant.cup.edu.cn` | 上游 |
| `SXW_COMPOSE_ID` | `3` | 默认应用 |
| `PROXY_API_KEY` | 空 | 本代理访问密码；配置 `SXW_COOKIE` 或非回环 `HOST` 时必填，缺失会停止启动 |
| `HOST` / `PORT` | `127.0.0.1` / `8787` | 监听 |
| `HISTORY_LIMIT` | `20` | 历史条数上限 |
| `MAX_CONCURRENCY` | `4` | 并发上限 |
| `QUEUE_TIMEOUT` | `30` | 排队等待并发名额的最长秒数；超时返回 503 `queue_timeout` |
| `SESSION_CLEANUP_TIMEOUT` | `5` | 会话清理限时；超时只记录未确认 |
| `UPSTREAM_TIMEOUT` | `240` | 上游读取超时 |
| `CORS_ORIGINS` | `http://localhost:5173,http://127.0.0.1:5173` | 浏览器跨域白名单，逗号分隔 |
| `USE_YOUKE` | `true` | 自动获取 `youke_sign` |
| `SXW_COOKIE` | 空 | app 8 需要 `cookie_vjuid_login`；app 3 可留空。只对 app 8 附带 |
| `SXW_APP8_IMAGES` | `false` | app 8 图片 `image_url` 表单字段；真实上游识别待联调 |
| `SXW_DONE_IS_COMPLETE` | `false` | 上游只用 `[DONE]` 结束时，先用样本确认再设为 true |
| `SXW_APP8_AUTH_TAG` | `本科生` | app 8 表单的 `auth_tag` |
| `SXW_APP8_MODEL_NAME` | `DeepSeek-V4` | app 8 表单的 `model_name` |
| `SXW_APP8_THINKING_BUDGET` | `1000` | app 8 思考预算 |
| `SXW_APP8_INTERNET_SEARCH` | `2` | app 8 联网搜索参数（1 开启 / 2 关闭） |
| `SXW_APP8_DEEP_SEARCH` | `2` | app 8 深度搜索参数（1 开启 / 2 关闭） |
| `SYSTEM_MODE` | `prepend` | system 消息并入当前问题 |
| `IGNORE_TOOLS` | `false` | 丢弃 agent 请求里的 tools/functions；末尾 tool 消息降级为带来源标记的纯文本 |
| `TRUST_ENV_PROXY` | `false` | 使用系统代理环境变量 |

单进程运行；并发锁在进程内，不要开多 worker。

---

## 7. 文件

```
cup-ai-openai-proxy/
├── app.py                # FastAPI 启动、路由、鉴权、CORS、request_id
├── config.py             # 配置、模型注册表、启动校验
├── errors.py             # ClientError / UpstreamError / request_id
├── protocol.py           # messages、think 标签、SSE 解析、OpenAI chunk
├── upstream.py           # 上游 HTTP、会话、SSEHandle、并发名额
├── service.py            # chat_core、prepare_request、sse_wrap
├── metrics.py            # 按模型的请求/错误/排队/首字耗时
├── requirements.txt
├── requirements-dev.txt
├── .env.example
├── .gitignore
├── start.ps1             # Windows 一键启动
├── Dockerfile
├── LICENSE
├── SECURITY.md
├── README.md
├── tests/
│   ├── test_proxy_offline.py  # 8 个评审回归用例
│   ├── test_unit.py           # 核心函数单元测试
│   ├── check_suite.py         # 用例数量与断言检查
│   └── manual/
│       ├── httpx_test.py      # 手工联调
│       └── sdk_test.py        # OpenAI SDK 手工联调
├── .github/workflows/tests.yml # CI 离线测试
└── docs/
    └── upstream-api.md   # 抓包/前端 chunk 的完整逆向记录
```

---

## 8. 自测

离线回归（不需要启动服务，也不需要 Cookie）：

```powershell
python -m pip install -r requirements-dev.txt
python tests\check_suite.py
python -m unittest discover -s tests -p "test_*.py" -v
```

`tests/check_suite.py` 会检查收集到的用例数（至少 8 个）并运行全部 `test_*.py`；当前共 37 个用例，包含评审的 8 个离线回归用例。

手工联调（先启动服务，设置 `PROXY_API_KEY`）：

```powershell
$env:PROXY_API_KEY = "你的代理密钥"
python tests\manual\httpx_test.py
python tests\manual\sdk_test.py
```

`tests/manual/sdk_test.py` 需要 `openai` 包（`requirements-dev.txt` 已包含）；`tests/manual/httpx_test.py` 只依赖 `httpx`。

如果本机 `NO_PROXY` 包含 `[::1]` 这类写法导致 httpx 0.29 报 `Invalid port: ':1]'`，测试脚本已使用 `trust_env=False` 规避；业务代码里的上游客户端也默认 `TRUST_ENV_PROXY=false`。

---

## 9. 参考项目

不是闭门造车，下面几个项目验证了「把网页会话封装成 OpenAI 接口」的通用套路，本项目的错误信封、SSE 聚合、模型别名和密钥鉴权沿用了它们的工程做法：

- [yizhipipihe/fanzha-ai-proxy](https://github.com/yizhipipihe/fanzha-ai-proxy)：国家反诈 AI 反代，FastAPI + httpx，`/v1/chat/completions`、`/v1/models`、SSE、`X-Chat-Key`、Token 刷新、代理密钥。石小问的请求/响应结构与它同属一套「compose 工作流」体系，字段命名高度相似。
- [Li-Guijiang/fanzha-ai](https://github.com/Li-Guijiang/fanzha-ai)：同类的早期版本。
- [zqbxdev/webchat2api](https://github.com/zqbxdev/webchat2api)：多 provider 的 Web→API 大工程，模型注册表、流式聚合、Bearer 鉴权、Docker 部署方式可参考。

---

## 10. 实测备注

- 游客即可调用；`GET /site/ai/compose_chat_conf?compose_id=3` 返回 `is_stream=1`。
- 直接 `POST /site/ai/compose_chat` 的 JSON 和 multipart/form-data 都能被接受。
- 上游强约束「仅用知识库参考信息回答」，问写代码/闲聊/通用问题时会被它自己的提示词拒答或答偏，这是智能体自身行为，代理不做改写。
- 部分请求会返回 `application/json` 而不是 SSE；本代理会从 `d.answer` 或 `runtime_node_output[node_key=25].output.answer` 提取答案。
- 上游模型名不固定（`deepseek-v3` / `deepseek-ai/DeepSeek-V4.1-Flash-1017`），代理统一回报请求里的 `model`。
- 上游返回空答案时，代理回退到石小问应用的标准 `unanswerable_message`，避免把空内容当 502 抛给客户端。

---

## 11. 稳定性与安全

- 并发名额：先限时排队（`QUEUE_TIMEOUT`），再创建会话、打开上游、消费响应；超时、取消或读取失败只释放一次；JSON 与 SSE 都在响应结束后释放。
- 流式结束：以 `e=1` 为完成信号；缺少完成事件、空流或损坏 JSON 都返回结构化 error，不伪造 `finish_reason=stop`。上游仅以 `[DONE]` 结束时先用样本确认，再设 `SXW_DONE_IS_COMPLETE=true`。
- 会话清理：先释放并发名额，再限时清理；`session_update` 需要 HTTP 200 且 `e=0`，失败回退 `session_delete`；未确认只记日志。
- 正文：app 8 不再剥离 `.gitignore` 前导点或代码缩进；ThinkFilter 只缓存可能组成标签的后缀，短答首字不再固定等待 16 个字符。
- 登录：Cookie 只发给 `compose_id=8`；配置 Cookie 或非回环监听时 `PROXY_API_KEY` 必填；`CORS_ORIGINS` 白名单；错误响应带 `request_id`；日志不记录 Cookie、会话标识或原始正文。
- 输入：末尾 `tool` 消息默认 400，`IGNORE_TOOLS=true` 才降级；`n` 只接受整数 1；`include_usage` 只接受布尔值；空 `model` 报错；`temperature`/`max_tokens` 写入 app 8 表单；app 8 图片需 `SXW_APP8_IMAGES=true`。
- 运行指标：`metrics.py` 按模型统计请求、成功/失败、错误类型、排队、首字和总耗时，返回 count/中位数/p95；`GET /metrics` 输出当前快照。指标在进程内，重启清零。
- 模块：`app.py` 只保留路由/启动/鉴权/CORS/request_id；`config`、`errors`、`protocol`、`upstream`、`service`、`metrics` 分别维护配置、错误信封、协议转换、上游会话、聊天编排和指标。
- 容器：Dockerfile 显式复制 `app.py` 与 `config/errors/protocol/upstream/service/metrics` 模块；`.dockerignore` 排除 `.git`、`.env.*`、`cookies.txt`、`secrets/`；示例端口绑定 `127.0.0.1:8787`。
- 测试：`tests/check_suite.py` 强制至少 8 个用例；当前 37 个；`.github/workflows/tests.yml` 在 push 和 PR 中运行同一套离线测试。

---

## 12. 登录票据生命周期与自动续期

- `cookie_vjuid_login` 是短时登录票据，有寿命；当前样本约 5 小时到期。到期后 app 8 session 返回 HTTP 200、`e=1`、`m=暂无权限`；本代理映射为 401 `upstream_login_expired`；Orbit 的 DeepSeek 会写“DeepSeek 暂时没有给出回答…”兜底。
- 浏览器 SSO 的刷新与 `.env`、Orbit `.dev.vars`、Cloudflare Pages secret 的静态副本分开。约每 5 小时需要同步一次，或使用自动续期。
- Orbit 生产把最新 Cookie 放在 D1 表 `runtime_secrets`（key `app8_cookie`），Worker 先读 D1，再回退 `SHIXIAOWEN_COOKIE`；`scripts/refresh-app8-cookie.py` 每 2 小时从 Edge SSO 读取新 Cookie，写入 D1、Pages secret、本地 `.dev.vars` 和本项目的 `.env`。Windows 任务计划名称：`Orbit-Refresh-App8-Cookie`。
- 自动续期依赖 Edge 的 SSO 会话；SSO/MFA 过期时仍然需要重新登录。学校修改登录协议或上游字段时，刷新脚本和表单字段要跟着改。绝对永久没有保证，长期自动续期可以做到。

---

## 使用声明

本项目仅用于个人学习、技术研究与非商业的自用测试场景，不作为任何生产服务或商业产品。

使用者不得将本项目用于以下用途：

- 违反适用法律法规或监管规定的行为；
- 未经授权访问、干扰、破坏任何系统、服务或网络；
- 绕过上游平台的访问控制、身份验证、计费、配额或安全机制；
- 批量注册、撞库、爬取、刷量、欺诈、骚扰或其他滥用行为；
- 侵犯他人知识产权、隐私或其他合法权益；
- 任何商业转售、付费代理、代充、代注册或变相牟利行为。

本项目与上游平台、学校及官方无关联，亦未获得其认可或授权。项目代码与文档按现状提供，不提供任何明示或暗示的担保；使用本项目产生的全部风险与后果由使用者自行承担。若权利人认为本项目内容侵犯其权益，请通过仓库 Issue 联系，核实后将及时处理。

---

## License

MIT. See [LICENSE](LICENSE).

## Security

Keep `.env` local; commit only `.env.example`. See [SECURITY.md](SECURITY.md).
