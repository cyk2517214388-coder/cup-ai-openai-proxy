"""sxw2api 离线回归测试。只依赖 requirements.txt 和标准库。

上游由 httpx.MockTransport 模拟，无需启动服务或提供登录凭据。
从仓库根目录执行：
    python -m unittest discover -s tests -p "test_*.py" -v
"""
import asyncio
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app as proxy
import config
from metrics import METRICS


class TimeoutBody(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b'{"e":0,'
        raise httpx.ReadTimeout("simulated timeout after headers")


def sse(*events):
    data = "".join("data: " + json.dumps(e) + "\n\n" for e in events)
    return httpx.Response(200, text=data, headers={"Content-Type": "text/event-stream"})


def packets(response):
    return [json.loads(line[5:]) for line in response.text.splitlines()
            if line.startswith("data:") and line[5:].strip() != "[DONE]"]


def join_field(chunks, name):
    return "".join(c["delta"].get(name, "") for chunk in chunks for c in chunk["choices"])


class OfflineProxyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        overrides = patch.multiple(
            config, USE_YOUKE=False, PROXY_API_KEY="", UPSTREAM_COOKIE="",
            SYSTEM_MODE="prepend", HISTORY_LIMIT=20,
        )
        overrides.start()
        self.addCleanup(overrides.stop)
        METRICS.reset()
        self.replies = []
        self.sent = []
        self.rt = proxy.Runtime()
        self.rt.sem = asyncio.Semaphore(1)
        self.rt.client = httpx.AsyncClient(
            transport=httpx.MockTransport(self.upstream), trust_env=False,
        )
        self.addAsyncCleanup(self.rt.client.aclose)
        state = patch.object(proxy.app.state, "rt", self.rt, create=True)
        state.start()
        self.addCleanup(state.stop)
        self.local = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=proxy.app),
            base_url="http://local.test", trust_env=False,
        )
        self.addAsyncCleanup(self.local.aclose)

    def upstream(self, request):
        if str(request.url).split("?")[0] == proxy.SESSION_URL:
            return httpx.Response(200, json={"e": 0, "d": "offline-session"})
        if str(request.url) in (proxy.SESSION_UPDATE_URL, proxy.SESSION_DELETE_URL):
            return httpx.Response(200, json={"e": 0})
        self.assertEqual(str(request.url), proxy.CHAT_URL)
        self.sent.append(request)
        return self.replies.pop(0)

    async def chat(self, reply, model="shixiaowen", **opts):
        self.replies.append(reply)
        body = {"model": model, "messages": [{"role": "user", "content": "测试"}]}
        return await self.local.post("/v1/chat/completions", json={**body, **opts})

    async def test_json_answer_fallback(self):
        data = {"answer": "", "ext": {"runtime_node_output": [
            {"node_key": "13", "output": {"answer": "3"}},
            {"node_key": "25", "output": {"answer": "青松六号"}},
        ]}}
        res = await self.chat(httpx.Response(200, json={"e": 0, "d": data}))
        self.assertEqual(res.json()["choices"][0]["message"]["content"], "青松六号")

    async def test_history(self):
        await self.chat(httpx.Response(200, json={"e": 0, "d": {"answer": "7"}}), messages=[
            {"role": "system", "content": "只回答数字"},
            {"role": "user", "content": "记住7"},
            {"role": "assistant", "content": "好的"},
            {"role": "user", "content": "几？"},
        ])
        data = json.loads(self.sent[0].content)
        self.assertEqual(data["content"], "只回答数字\n\n几？")
        self.assertEqual(data["history"], [
            {"role": "user", "content": "记住7"}, {"role": "assistant", "content": "好的"},
        ])

    async def test_split_tags_and_late_usage(self):
        parts = ["<thi", "nk>A</th", "ink>你", "&lt;thi", "nk&gt;B&lt;/think&gt;好"]
        events = [{"e": 0, "d": {"answer": p}} for p in parts]
        events.append({"e": 1, "d": {"answer": "".join(parts)}})
        usage = {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8}
        events.append({"e": 0, "d": {"ext": {"original_stream": json.dumps({"usage": usage})}}})
        res = await self.chat(sse(*events), stream=True, stream_options={"include_usage": True})
        chunks = packets(res)
        self.assertEqual(join_field(chunks, "content"), "你好")
        self.assertEqual(join_field(chunks, "reasoning_content"), "AB")
        self.assertEqual(chunks[-1]["usage"], usage)
        self.assertTrue(res.text.rstrip().endswith("data: [DONE]"))

    async def test_timeout_releases_capacity(self):
        # 并发上限为 1，读取响应体超时后，下一次普通请求应能获得名额。
        with patch.object(proxy.LOG, "exception"):
            res = await self.chat(httpx.Response(200, stream=TimeoutBody(),
                                                 headers={"Content-Type": "application/json"}))
        self.assertFalse(self.rt.sem.locked(), f"HTTP {res.status_code} 后并发名额未归还")
        ok = await self.chat(httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}}))
        self.assertEqual(ok.status_code, 200)
        self.assertIn(res.status_code, (502, 504))

    async def test_app8_preserves_filename(self):
        def answer():
            return httpx.Response(200, json={"e": 0, "d": {"answer": ".gitignore"}})
        normal = await self.chat(answer(), model="app:8")
        streamed = await self.chat(answer(), model="app:8", stream=True)
        a = normal.json()["choices"][0]["message"]["content"]
        b = join_field(packets(streamed), "content")
        self.assertEqual((a, b), (".gitignore", ".gitignore"))

    async def check_form_option(self, field, value):
        # 这里检查代理是否发送了参数，不假设真实上游会采纳这些参数。
        reply = httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}})
        res = await self.chat(reply, model="app:8", **{field: value})
        if res.status_code == 400:
            self.assertIn(field, str(res.json()["error"]))
            return
        self.assertEqual(res.status_code, 200)
        part = f'name="{field}"\r\n\r\n{value}\r\n'.encode()
        self.assertTrue(part in self.sent[-1].content, f"{field} 已接受但未写入表单")

    async def test_app8_temperature(self):
        await self.check_form_option("temperature", 0.3)

    async def test_app8_max_tokens(self):
        await self.check_form_option("max_tokens", 17)

    async def test_incomplete_stream_does_not_report_success(self):
        res = await self.chat(sse({"e": 0, "d": {"answer": "只收到前半句"}}), stream=True)
        if res.status_code in (502, 504):
            return
        chunks = packets(res)
        self.assertFalse(any(c.get("finish_reason") == "stop" for part in chunks
                             for c in part.get("choices", [])), "缺少结束事件却返回 stop")
        self.assertTrue(any("error" in part for part in chunks))

    async def test_auth_required(self):
        with patch.object(config, "PROXY_API_KEY", "secret"):
            res = await self.local.post("/v1/chat/completions", json={
                "model": "shixiaowen",
                "messages": [{"role": "user", "content": "测试"}],
            })
        self.assertEqual(res.status_code, 401)
        self.assertEqual(self.sent, [])

    async def test_omitted_model_uses_default(self):
        self.replies.append(httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}}))
        res = await self.local.post("/v1/chat/completions", json={
            "messages": [{"role": "user", "content": "测试"}],
        })
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.json()["choices"][0]["message"]["content"], "OK")
        self.assertEqual(json.loads(self.sent[0].content)["content"], "测试")

    async def test_validation_errors(self):
        base = {"model": "shixiaowen", "messages": [{"role": "user", "content": "测试"}]}
        cases = [
            {**base, "n": True},
            {**base, "model": ""},
            {**base, "stream_options": {"include_usage": "false"}},
            {**base, "max_tokens": 10, "max_completion_tokens": 20},
        ]
        for body in cases:
            res = await self.local.post("/v1/chat/completions", json=body)
            self.assertEqual(res.status_code, 400, body)
        self.assertEqual(self.sent, [])

    async def test_trailing_tool_result(self):
        messages = [
            {"role": "user", "content": "查一下"},
            {"role": "assistant", "content": "", "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": "f", "arguments": "{}"}}
            ]},
            {"role": "tool", "tool_call_id": "call_1", "content": "结果"},
        ]
        res = await self.local.post("/v1/chat/completions", json={
            "model": "shixiaowen", "messages": messages,
        })
        self.assertEqual(res.status_code, 400)
        self.assertEqual(res.json()["error"]["param"], "messages[2]")
        self.assertEqual(self.sent, [])

        with patch.object(config, "IGNORE_TOOLS", True):
            self.replies.append(httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}}))
            res = await self.local.post("/v1/chat/completions", json={
                "model": "shixiaowen", "messages": messages,
            })
        self.assertEqual(res.status_code, 200)
        data = json.loads(self.sent[0].content)
        self.assertIn("[工具结果]", data["content"])
        self.assertIn("结果", data["content"])
        self.assertEqual(data["history"], [])

    async def test_app8_image_opt_in(self):
        messages = [{"role": "user", "content": [
            {"type": "text", "text": "看图"},
            {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}},
        ]}]
        res = await self.local.post("/v1/chat/completions", json={
            "model": "app:8", "messages": messages,
        })
        self.assertEqual(res.status_code, 400)
        self.assertEqual(self.sent, [])

        self.replies.append(httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}}))
        with patch.object(config, "APP8_IMAGES", True):
            res = await self.local.post("/v1/chat/completions", json={
                "model": "app:8", "messages": messages,
            })
        self.assertEqual(res.status_code, 200)
        part = b'name="image_url"\r\n\r\n["https://example.com/a.png"]\r\n'
        self.assertIn(part, self.sent[-1].content)

    async def test_finish_reason_length(self):
        reply = sse({"e": 1, "d": {"answer": "x", "finish_reason": "length"}})
        res = await self.chat(reply, stream=False)
        self.assertEqual(res.json()["choices"][0]["finish_reason"], "length")
        res = await self.chat(sse({"e": 1, "d": {"answer": "x", "finish_reason": "length"}}), stream=True)
        chunks = packets(res)
        self.assertEqual(chunks[-1]["choices"][0]["finish_reason"], "length")

    async def test_malformed_sse(self):
        bad = httpx.Response(
            200,
            text="data: {bad}\n\n",
            headers={"Content-Type": "text/event-stream"},
        )
        res = await self.chat(bad, stream=True)
        chunks = packets(res)
        self.assertTrue(any("error" in part for part in chunks))
        self.assertFalse(any(c.get("finish_reason") == "stop" for part in chunks
                             for c in part.get("choices", [])))

    async def test_done_only_is_incomplete_by_default(self):
        done_only = httpx.Response(
            200,
            text="data: [DONE]\n\n",
            headers={"Content-Type": "text/event-stream"},
        )
        res = await self.chat(done_only, stream=True)
        chunks = packets(res)
        self.assertTrue(any("error" in part for part in chunks))
        self.assertFalse(any(c.get("finish_reason") == "stop" for part in chunks
                             for c in part.get("choices", [])))

    async def test_session_cleanup_fallback(self):
        calls = []

        async def handler(request):
            calls.append(str(request.url))
            if str(request.url) == proxy.SESSION_UPDATE_URL:
                return httpx.Response(500, json={"e": 1})
            if str(request.url) == proxy.SESSION_DELETE_URL:
                return httpx.Response(200, json={"e": 0})
            return httpx.Response(404)

        client = httpx.AsyncClient(
            transport=httpx.MockTransport(handler), trust_env=False,
        )
        self.addAsyncCleanup(client.aclose)
        self.rt.client = client
        ok = await proxy.delete_session(self.rt, 8, "sid")
        self.assertTrue(ok)
        self.assertEqual(calls, [proxy.SESSION_UPDATE_URL, proxy.SESSION_DELETE_URL])

    async def test_session_cleanup_timeout(self):
        async def handler(request):
            await asyncio.sleep(0.2)
            return httpx.Response(200, json={"e": 0})

        client = httpx.AsyncClient(
            transport=httpx.MockTransport(handler), trust_env=False,
        )
        self.addAsyncCleanup(client.aclose)
        self.rt.client = client
        with patch.object(config, "SESSION_CLEANUP_TIMEOUT", 0.01):
            cleaner = proxy.SessionCleaner(self.rt, 8, "sid")
            await cleaner()
        self.assertTrue(cleaner.done)

    async def test_metrics_record_success_and_total(self):
        res = await self.chat(
            httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}})
        )
        self.assertEqual(res.status_code, 200)
        metrics_res = await self.local.get("/metrics")
        self.assertEqual(metrics_res.status_code, 200)
        bucket = metrics_res.json()["models"]["shixiaowen"]
        self.assertEqual(bucket["requests"], 1)
        self.assertEqual(bucket["successes"], 1)
        self.assertEqual(bucket["error_types"], {})
        self.assertEqual(bucket["queue_seconds"]["count"], 1)
        self.assertEqual(bucket["total_seconds"]["count"], 1)

    async def test_metrics_record_stream_first_token(self):
        res = await self.chat(
            sse(
                {"e": 0, "d": {"answer": "x"}},
                {"e": 1, "d": {"answer": "x"}},
            ),
            stream=True,
        )
        self.assertEqual(res.status_code, 200)
        metrics_res = await self.local.get("/metrics")
        bucket = metrics_res.json()["models"]["shixiaowen"]
        self.assertGreaterEqual(bucket["first_token_seconds"]["count"], 1)
        self.assertEqual(bucket["successes"], 1)

    async def test_metrics_record_stream_error(self):
        await self.chat(sse({"e": 0, "d": {"answer": "half"}}), stream=True)
        metrics_res = await self.local.get("/metrics")
        bucket = metrics_res.json()["models"]["shixiaowen"]
        self.assertGreaterEqual(bucket["errors"], 1)
        self.assertGreaterEqual(
            bucket["error_types"].get("upstream_incomplete_stream", 0), 1
        )

    async def test_queue_timeout_before_session(self):
        calls = []

        async def handler(request):
            calls.append(str(request.url))
            return httpx.Response(500, json={"e": 1})

        client = httpx.AsyncClient(
            transport=httpx.MockTransport(handler), trust_env=False,
        )
        self.addAsyncCleanup(client.aclose)
        self.rt.client = client
        self.rt.sem = asyncio.Semaphore(0)
        with patch.object(config, "QUEUE_TIMEOUT", 0.01):
            res = await self.chat(
                httpx.Response(200, json={"e": 0, "d": {"answer": "OK"}}),
                model="app:8",
            )
        self.assertEqual(res.status_code, 503)
        self.assertEqual(calls, [])
        self.assertEqual(self.sent, [])

    async def test_request_id_header_and_error(self):
        with patch.object(config, "PROXY_API_KEY", "secret"):
            res = await self.local.post(
                "/v1/chat/completions",
                headers={"X-Request-ID": "req_test"},
                json={"model": "shixiaowen", "messages": [{"role": "user", "content": "测试"}]},
            )
        self.assertEqual(res.status_code, 401)
        self.assertEqual(res.headers.get("X-Request-ID"), "req_test")
        self.assertEqual(res.json()["error"]["request_id"], "req_test")

    async def test_cors_rejects_unknown_origin(self):
        res = await self.local.options(
            "/v1/chat/completions",
            headers={
                "Origin": "https://evil.example",
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "authorization",
            },
        )
        self.assertNotEqual(
            res.headers.get("access-control-allow-origin"),
            "https://evil.example",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
