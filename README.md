# 中国石油大学（北京）智能体反向代理服务 (sxw2api)

> 本项目仅用于个人学习、技术研究与自用测试。禁止用于任何违法违规、未授权访问、侵犯他人权益、批量滥用或商业牟利用途。使用本项目产生的一切后果由使用者自行承担；本项目与上游平台、学校及官方无关联。

本项目将中国石油大学（北京）的智能体（石小问 app 3、DeepSeek 内网 app 8）的私有通信接口封装为兼容常用 OpenAI 接口格式的 RESTful API 服务。

石小问 app 3 游客即可问答；DeepSeek 内网 app 8 需要登录 Cookie（`cookie_vjuid_login`）。支持多轮 `history`、`chat_only_id`、图片 URL、深度搜索参数，流式（SSE）与非流式响应；自动剥离上游泄漏的 `<think>...</think>` 推理内容并放进 `reasoning_content`。可通过自定义 OpenAI 接口接入 Chatbox、Cherry Studio、NextChat、LobeChat、OneAPI / New API 等主流客户端；具体可用功能取决于客户端配置和上游能力。

> 本项目是独立的协议适配服务；完整 OpenAI API 的其余部分由客户端/上游承担；兼容模型名指向中国石油大学（北京）的智能体平台；上游内容范围、账户配额及使用规则仍然适用。接口支持范围见下文。

- `GET /v1/models`
- `POST /v1/chat/completions`（流式 SSE / 非流式 JSON）
- `GET /v1/models/{id}`
- `GET /health`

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

默认监听 `http://127.0.0.1:8787`，API 根地址为 `http://127.0.0.1:8787/v1`。本机当前把代理跑在 `8788`（给 Orbit 本地预览的 8787 留位）；下面示例用 8787，按实际端口替换。

不建 `.env` 也能直接跑（全部走默认值）。脚本会自动读取同目录 `.env`；需要改端口/鉴权时再复制 `.env`。

Docker：

```bash
docker build -t sxw2api .
docker run -d --name sxw2api -p 8787:8787 \
  -e PROXY_API_KEY=sk-your-secret \
  sxw2api
```

---

## 3. 调用示例

### 3.1 模型列表

```bash
curl http://127.0.0.1:8787/v1/models
```

### 3.2 非流式

```bash
curl http://127.0.0.1:8787/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer sk-no-key" \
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
  -H "Authorization: Bearer sk-no-key" \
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
    api_key="sk-no-key",  # 未设置 PROXY_API_KEY 时任意占位值均可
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
| API Key | 未设 `PROXY_API_KEY` 时填任意 `sk-...`；设了就填该值 |
| Model | `shixiaowen` 或 `shixiaowen-deep` |

### 3.6 本地 agent 接入

这个代理只实现 Chat Completions 协议；石小问上游没有 tool/function 调用能力。接本地 agent 有两种用法。

**A. 当主模型（适合校务问答、纯聊天）**

把 agent 的 OpenAI base_url 指向 `http://127.0.0.1:8787/v1`，model 填 `shixiaowen`。如果 agent 每次请求都带 `tools`/`functions`，在 `.env` 里加：

```ini
IGNORE_TOOLS=true
```

代理会丢弃 tools/functions 字段继续走纯聊天。agent 收不到 `tool_calls`，依赖工具调用的任务会停住；这类 agent 需关闭工具调用，或改用下面的 B 方案。

**B. 当知识库工具（推荐）**

主 agent 用本地通用模型（Qwen / DeepSeek / Llama 等）做规划、写代码、跑命令；把石小问包装成一个只读工具，只回答校园问题：

```python
import httpx

def ask_shixiaowen(question: str) -> str:
    resp = httpx.post(
        "http://127.0.0.1:8787/v1/chat/completions",
        headers={"Authorization": "Bearer sk-placeholder"},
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
    api_key="sk-placeholder",
    model="shixiaowen",
)
```

环境变量方式：

```powershell
$env:OPENAI_BASE_URL="http://127.0.0.1:8787/v1"
$env:OPENAI_API_KEY="sk-placeholder"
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
| `app:<id>` / `<id>` | 任意 | 直接指定站内 `compose_id`；`app:8` 自动使用 app 8 表单 |

通过 `SXW_MODELS` 可追加：

```json
{"my-agent":{"compose_id":3,"deep":false}}
```

### 4.1 app 8：DeepSeek 内网

`app=8` 是站内默认的通用 DeepSeek 应用，页面标题「DeepSeek 内网」，描述是「基于DeepSeek V3/V4-flash接口的通用问答助手」。它没有知识库，走 `compose_chat` 的 multipart 表单：

- 需要登录 Cookie `cookie_vjuid_login`；游客态会返回 401「请重新登陆」/ 会话接口「暂无权限」。只填这一个 Cookie 就能调用。
- 表单字段：`content`、`compose_id=8`、`auth_tag=本科生`、`deep_search=2`、`model_name=DeepSeek-V4`、`internet_search=2`、`thinking_budget=1000`、`execution_context[agent]=build`、`session_id`、`chat_only_id`，以及 `history[i][role]` / `history[i][content]`。
- 代理每次请求先 `GET /site/voom/get_new_session_id?compose_id=8`，完成后 `POST /site/voom/session_update` 设 `is_delete=1` 删除会话，避免在用户历史里留下测试会话。
- 可用别名：`deepseek-inner`、`deepseek`、`deepseek-v4`、`ds-inner`；`app:8` 也会自动套用这套表单。
- `.env` 示例（Cookie 值只放本地 `.env`，仓库只留 `.env.example` 占位）：

```ini
SXW_COOKIE=cookie_vjuid_login=...
SXW_APP8_AUTH_TAG=本科生
SXW_APP8_MODEL_NAME=DeepSeek-V4
SXW_APP8_THINKING_BUDGET=1000
SXW_APP8_INTERNET_SEARCH=2
SXW_APP8_DEEP_SEARCH=2
```

- `SXW_APP8_INTERNET_SEARCH=1` 可试联网搜索；`thinking_budget` 控制思考预算，调低会更快。登录 Cookie 过期后更新 `SXW_COOKIE` 并重启代理。
- app 8 的最终答案在 `content`，思考过程在 `reasoning_content`；代理会剥离 `<think>...</think>`。

---

## 5. 支持的请求参数

| 参数 | 处理 |
|---|---|
| `model` | 必需，映射到 `compose_id` |
| `messages` | 必需；`system/developer/user/assistant`；支持 `content` 字符串或 `[{type:"text"}, {type:"image_url"}]` |
| `stream` | `true` 走 SSE，`false` 走 JSON |
| `stream_options.include_usage` | 流式末尾追加 usage 包 |
| `temperature` | 0~2，透传给上游 |
| `max_tokens` / `max_completion_tokens` | 透传为 `max_tokens` |
| `n` | 仅支持 1 |
| `tools` / `functions` | 返回 400；上游没有工具调用协议 |
| `response_format` | 仅支持 `{"type":"text"}` |
| `history` | 由 `messages` 自动生成，最多 `HISTORY_LIMIT` 条 |
| 图片 | 最后一个 user 消息里的 `image_url` 会作为 `image_url` 数组传给上游 |

上游没有 tokenizer，`usage` 来自上游 `original_stream`；拿不到时省略。

---

## 6. 配置

见 `.env.example`。常用：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SXW_BASE_URL` | `https://assistant.cup.edu.cn` | 上游 |
| `SXW_COMPOSE_ID` | `3` | 默认应用 |
| `PROXY_API_KEY` | 空 | 本代理访问密码 |
| `HOST` / `PORT` | `127.0.0.1` / `8787` | 监听 |
| `HISTORY_LIMIT` | `20` | 历史条数上限 |
| `MAX_CONCURRENCY` | `4` | 并发上限 |
| `UPSTREAM_TIMEOUT` | `240` | 上游读取超时 |
| `USE_YOUKE` | `true` | 自动获取 `youke_sign` |
| `SXW_COOKIE` | 空 | app 8 需要 `cookie_vjuid_login`；app 3 可留空 |
| `SXW_APP8_AUTH_TAG` | `本科生` | app 8 表单的 `auth_tag` |
| `SXW_APP8_MODEL_NAME` | `DeepSeek-V4` | app 8 表单的 `model_name` |
| `SXW_APP8_THINKING_BUDGET` | `1000` | app 8 思考预算 |
| `SXW_APP8_INTERNET_SEARCH` | `2` | app 8 联网搜索参数（1 开启 / 2 关闭） |
| `SXW_APP8_DEEP_SEARCH` | `2` | app 8 深度搜索参数（1 开启 / 2 关闭） |
| `SYSTEM_MODE` | `prepend` | system 消息并入当前问题 |
| `IGNORE_TOOLS` | `false` | 丢弃 agent 请求里的 tools/functions，走纯聊天 |
| `TRUST_ENV_PROXY` | `false` | 使用系统代理环境变量 |

单进程运行；并发锁在进程内，不要开多 worker。

---

## 7. 文件

```
sxw-openai-proxy/
├── app.py                # 全部代理逻辑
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
│   ├── unit_test.py      # JSON 节点提取 / ThinkFilter / history 构造
│   ├── httpx_test.py     # 直连测试：system / history / 错误请求
│   └── sdk_test.py       # OpenAI SDK 测试：非流式 + 流式
└── docs/
    └── upstream-api.md   # 抓包/前端 chunk 的完整逆向记录
```

---

## 8. 自测

先启动服务，再另开一个终端：

```powershell
python -m pip install -r requirements-dev.txt
python tests\unit_test.py    # JSON 节点提取 / ThinkFilter / history 构造
python tests\httpx_test.py   # system 消息、history 多轮、空 messages 错误
python tests\sdk_test.py     # 官方 OpenAI SDK：非流式 + 流式
```

`tests/sdk_test.py` 需要 `openai` 包（`requirements-dev.txt` 已包含）；`tests/httpx_test.py` 只依赖 `httpx`。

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
