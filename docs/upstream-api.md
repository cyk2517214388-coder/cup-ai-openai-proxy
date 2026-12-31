# 石小问上游协议逆向记录

目标：`https://assistant.cup.edu.cn/page/front/Mnewdesign/chat?app=3`

抓取时间：2026-12 / 前端 chunk 版本 `entry.babd0d80.js`

---

## 1. 站点形态

- `/page` 下是 Nuxt 3 单页应用，入口 `/page/_nuxt/entry.babd0d80.js`。
- `GET /page/js/baseConfig.js`：

```json
{
  "routeBasePath": "/page",
  "apiBasePath": "",
  "cookieKey": "cookie_vjuid_login",
  "ssr": false,
  "enableModule": ["site", "backstage", "app", "agentSquare", "front", "portal"],
  "envWebid": "cup",
  "webid": "cup"
}
```

- 前端把所有接口映射放在 `entry` 里的 `gne` 对象，例如：

```js
site/chatRobot     -> /site/ai/compose_chat
site/get_new_session_id -> /site/voom/get_new_session_id
site/chat          -> /chat/knowledge_base_chat_v2_random
site/createTempApp -> /site/ragflow/create_chat_assistant
site/searchContent_v2_stream -> /site/ragflow/converse_with_chat_assistant
```

石小问 `?app=3` 走的是 `site/chatRobot`，即 `/site/ai/compose_chat`。

---

## 2. 关键前端 chunk

| 文件 | 作用 |
|---|---|
| `useAppHook.a5f90d9b.js` | 发送请求、SSE 解析、`chat_only_id`、`session_id` 兜底 |
| `session.51af82d2.js` | `createSessionIdBeforeSend()` → `site/get_new_session_id` |
| `index.583a8e2f.js` | 聊天页主体，构造完整请求体、历史、深度搜索、图片等 |
| `appConfig.152a25b6.js` | 应用配置、接口映射 |

浏览器发送 POST 时使用 `jsonToFormData()` 递归转成 `multipart/form-data`；直接发 `application/json` 同样可用。

---

## 3. 请求体

```json
{
  "compose_id": 3,
  "content": "用户这一轮的问题",
  "history": [
    {"role": "user", "content": "上一轮问题"},
    {"role": "assistant", "content": "上一轮回答"}
  ],
  "chat_only_id": "31798640571309f2",
  "client_type": "pc",
  "deep_search": 2,
  "internet_search": 2
}
```

说明：

- `compose_id` 来自 `?app=`，石小问是 3。
- `history` 是前端从当前卡片的 QA 列表里截取最近 `history_num*2` 条（`history_num=3`）。
- `chat_only_id` 由前端生成：`compose_id + Date.now() + 随机串`。
- `deep_search`：深度思考关闭为 2，开启为 1。
- `internet_search`：默认 2。
- `session_id`：由 `GET /site/voom/get_new_session_id?compose_id=3` 获得，形如 `6b35132e0731f_0`。前端会先建会话再发送。
- `youke_sign`：`GET /site/voom/youke_id` 返回，形如 `1798640585188_0172990338c84753`。
- `image_url`：最后一条 user 消息里的图片 URL 数组。
- `model_name`、`temperature`、`max_tokens` 在实测中不会报错，会被 start 节点记录。

### 3.1 为什么本代理不默认传 session_id

带 `session_id` + `history` 时，部分请求（尤其短答/安全路径）上游会返回：

```json
{"e":0,"d":{"answer":"","ext":{"runtime_node_output":[...]}}}
```

`d.answer` 为空，答案在节点输出里。不带 `session_id`、只传 `history` 时，上游仍然能正确使用历史，并且大多数情况下直接走 SSE。因此代理默认只发 `history` + `chat_only_id`，把兼容风险降到最低。

---

## 4. SSE 事件

```
data: {"e":0,"m":"操作成功","d":{"type":"0","answer":"你","ext":{"original_stream":"..."}}}
data: {"e":0,"m":"操作成功","d":{"type":"0","answer":"好","ext":{"original_stream":"..."}}}
data: {"e":1,"m":"操作成功","d":{"type":"0","answer":"","ext":{"original_stream":"...finish_reason:stop..."}}}
data: {"e":0,"m":"操作成功","d":{"type":"0","answer":"","ext":{"original_stream":"...usage..."}}}
```

- `d.answer`：增量文本。
- `d.ext.original_stream`：上游模型原始 OpenAI chunk 字符串，里面含 `model`、`choices[0].delta.content`、`finish_reason`、`usage`。
- `e=1`：主回答结束。之后可能还有一包 `e=0` 的 usage。
- 实测模型：`deepseek-v3`、`deepseek-ai/DeepSeek-V4.1-Flash-1017`（随时可能变化）。
- `usage` 示例：

```json
{
  "prompt_tokens": 1290,
  "completion_tokens": 403,
  "total_tokens": 1693,
  "completion_tokens_details": {"reasoning_tokens": 331}
}
```

---

## 5. JSON 兜底路径

部分短答/安全/审核路径返回 `application/json`：

```json
{
  "e": 0,
  "d": {
    "type": "0",
    "answer": "",
    "ext": {
      "runtime_node_output": [
        {"node_key": "start", "output": {"content": "...", "chat_only_id": "..."}},
        {"node_key": "25", "output": {"answer": "青松六号"}},
        {"node_key": "13", "output": {"answer": "青松六号"}},
        {"node_key": "11", "output": {"answer": "", "message_id": "..."}},
        {"node_key": "5", "output": {"answer": "", "message_id": "..."}}
      ]
    }
  },
  "m": "操作成功"
}
```

- 正常 RAG 流里，`node_key=25` 的 `answer` 是「合规」；`node_key=13` 有时是数字（流程计数/评分）。这时答案在 SSE 的 `d.answer` 里。
- 短答 JSON 路径里，`node_key=25` 直接是最终答案。本代理优先取 `node_key=25`，过滤「合规/违规」字样和纯数字节点。

---

## 6. `<think>` 处理

上游有时把模型思考原文直接混在 `d.answer`：

```
<think>我们需要回答用户问题……</think>正文答案
```

也有 HTML 转义形态 `&lt;think&gt;...&lt;/think&gt;`。前端用 `splitThinkContent()` / `processString()` 拆开；本代理用 `ThinkFilter` 跨 SSE chunk 做状态机拆分：

- 正文 → OpenAI `delta.content` / `message.content`
- 思考 → `delta.reasoning_content` / `message.reasoning_content`

---

## 7. 实测命令

### 7.1 最小请求（SSE）

```bash
curl -N 'https://assistant.cup.edu.cn/site/ai/compose_chat' \
  -H 'Content-Type: application/json' \
  -H 'Origin: https://assistant.cup.edu.cn' \
  -H 'Referer: https://assistant.cup.edu.cn/page/front/Mnewdesign/chat?app=3' \
  -d '{"compose_id":3,"content":"你好","chat_only_id":"3179864000000abc"}'
```

### 7.2 多轮 history

```json
{
  "compose_id": 3,
  "content": "我的暗号是什么？只回答暗号本身。",
  "chat_only_id": "31798640571309f2",
  "history": [
    {"role": "user", "content": "记住：我的暗号是青松六号。回答“已记住”。"},
    {"role": "assistant", "content": "已记住。"}
  ]
}
```

### 7.3 游客标识

```bash
curl 'https://assistant.cup.edu.cn/site/voom/youke_id'
# {"e":0,"d":"1798640585188_0172990338c84753","m":"操作成功"}
```

### 7.4 应用配置

```bash
curl 'https://assistant.cup.edu.cn/site/ai/compose_list'
# id=3 石小问；id=60 小图；id=50 本科招生
# 实测 id=60 可用；id=50 返回 ai_plugin.id不存在（上游配置问题）
curl 'https://assistant.cup.edu.cn/site/ai/compose_detail?id=3'
curl 'https://assistant.cup.edu.cn/site/ai/compose_chat_conf?compose_id=3'
# {"e":0,"d":{"is_stream":1},"m":"操作成功"}
```

---

## 8. 上游限制

- 游客可用，但站点仍可能按 IP/会话限流，返回 `e!=0` 或 `429`。
- 智能体的系统提示词要求「严格仅用知识库参考信息回答」，所以通用问题、代码、闲聊会答偏或拒答；这是上游策略。
- 模型名、后端模型、回答长度随时可能变化。
- 返回 `e=1` 但 `d` 为空数组时是错误（例如 `compose_id不能为空`），本代理映射为 OpenAI error。
