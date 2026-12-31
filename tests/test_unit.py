"""核心函数的离线单元测试，不访问网络。"""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app as proxy
import config


class UnitTests(unittest.TestCase):
    def test_json_node_fallback(self):
        obj = {"e": 0, "d": {"answer": "", "ext": {"runtime_node_output": [
            {"node_key": "13", "output": {"answer": "3"}},
            {"node_key": "25", "output": {"answer": "青松六号"}},
        ]}}}
        self.assertEqual(proxy.extract_json_answer(obj)[0], "青松六号")

    def test_json_direct(self):
        obj = {"e": 0, "d": {"answer": "直接答案", "ext": {}}}
        self.assertEqual(proxy.extract_json_answer(obj)[0], "直接答案")

    def test_json_error_mapping(self):
        with self.assertRaises(proxy.UpstreamError) as ctx:
            proxy.extract_json_answer({"e": 1, "d": [], "m": "compose_id 不能为空"})
        self.assertEqual(ctx.exception.status_code, 502)
        with self.assertRaises(proxy.UpstreamError) as ctx:
            proxy.extract_json_answer({"e": 10042, "d": [], "m": "请重新登陆"})
        self.assertEqual(ctx.exception.status_code, 401)
        self.assertEqual(ctx.exception.code, "upstream_login_expired")
        with self.assertRaises(proxy.UpstreamError) as ctx:
            proxy.extract_json_answer({"e": 1, "d": [], "m": "暂无权限"})
        self.assertEqual(ctx.exception.status_code, 401)
        self.assertEqual(ctx.exception.code, "upstream_login_expired")

    def test_think_filter_tags(self):
        f = proxy.ThinkFilter()
        self.assertEqual(f.feed("你"), ("你", ""))
        self.assertEqual(f.feed("<thi"), ("", ""))
        self.assertEqual(f.feed("nk>A</th"), ("", "A"))
        self.assertEqual(f.feed("ink>B"), ("B", ""))
        self.assertEqual(f.flush(), ("", ""))

    def test_think_filter_no_delay(self):
        f = proxy.ThinkFilter()
        self.assertEqual(f.feed("你好"), ("你好", ""))

    def test_build_messages(self):
        content, history, images = proxy.build_messages([
            {"role": "system", "content": "只回答数字"},
            {"role": "user", "content": "问题1"},
            {"role": "assistant", "content": "答1"},
            {"role": "user", "content": "问题2"},
        ])
        self.assertEqual(content, "只回答数字\n\n问题2")
        self.assertEqual(history, [
            {"role": "user", "content": "问题1"},
            {"role": "assistant", "content": "答1"},
        ])
        self.assertEqual(images, [])

    def test_app8_defaults_for_alias(self):
        spec = proxy.with_app_defaults({"compose_id": 8})
        self.assertTrue(spec["form"])
        self.assertTrue(spec["session"])
        self.assertEqual(spec["compose_id"], 8)
        self.assertEqual(proxy.resolve_model("app:8")["model_name"], proxy.APP8_MODEL_NAME)
        self.assertIsNone(proxy.resolve_model("nope"))

    def test_trailing_tool_default(self):
        messages = [
            {"role": "user", "content": "查一下"},
            {"role": "assistant", "content": "", "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": "f", "arguments": "{}"}}
            ]},
            {"role": "tool", "tool_call_id": "call_1", "content": "结果"},
        ]
        with self.assertRaises(proxy.ClientError) as ctx:
            proxy.build_messages(messages)
        self.assertEqual(ctx.exception.param, "messages[2]")
        with patch.object(config, "IGNORE_TOOLS", True):
            content, history, _ = proxy.build_messages(messages)
        self.assertIn("[工具结果]", content)
        self.assertIn("结果", content)
        self.assertEqual(history, [])

    def test_validation(self):
        base = {"model": "shixiaowen", "messages": [{"role": "user", "content": "hi"}]}
        with self.assertRaises(proxy.ClientError):
            proxy.prepare_request({**base, "n": True})
        with self.assertRaises(proxy.ClientError):
            proxy.prepare_request({**base, "model": ""})
        with self.assertRaises(proxy.ClientError):
            proxy.prepare_request({**base, "stream_options": {"include_usage": "false"}})
        with self.assertRaises(proxy.ClientError):
            proxy.prepare_request({**base, "max_tokens": 10, "max_completion_tokens": 20})

    def test_omitted_model_uses_default(self):
        base = {"messages": [{"role": "user", "content": "hi"}]}
        model, _, _, _, _ = proxy.prepare_request(base)
        self.assertEqual(model, proxy.DEFAULT_MODEL)

    def test_app8_images_opt_in(self):
        messages = [{"role": "user", "content": [
            {"type": "text", "text": "看图"},
            {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}},
        ]}]
        base = {"model": "app:8", "messages": messages}
        with patch.object(config, "APP8_IMAGES", False):
            with self.assertRaises(proxy.ClientError) as ctx:
                proxy.prepare_request(base)
            self.assertEqual(ctx.exception.code, "app8_images_unverified")
        with patch.object(config, "APP8_IMAGES", True):
            _, spec, payload, _, _ = proxy.prepare_request(base)
            fields = proxy.build_form_fields(payload)
        self.assertTrue(spec["form"])
        self.assertIn("image_url", fields)

    def test_cookie_isolation(self):
        with patch.object(config, "UPSTREAM_COOKIE", "cookie_vjuid_login=dummy"):
            self.assertNotIn("Cookie", proxy.upstream_headers(3))
            self.assertIn("Cookie", proxy.upstream_headers(8))

    def test_validate_config(self):
        with patch.multiple(
            config,
            UPSTREAM_COOKIE="cookie_vjuid_login=dummy",
            PROXY_API_KEY="",
            HOST="127.0.0.1",
        ):
            with self.assertRaises(RuntimeError):
                proxy.validate_config()
        with patch.multiple(
            config,
            UPSTREAM_COOKIE="cookie_vjuid_login=dummy",
            PROXY_API_KEY="secret",
            HOST="127.0.0.1",
        ):
            proxy.validate_config()
        with patch.multiple(config, UPSTREAM_COOKIE="", PROXY_API_KEY="", HOST="0.0.0.0"):
            with self.assertRaises(RuntimeError):
                proxy.validate_config()


if __name__ == "__main__":
    unittest.main(verbosity=2)
