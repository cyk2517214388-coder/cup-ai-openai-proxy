import os
import httpx
from openai import OpenAI

api_key = os.getenv("PROXY_API_KEY", "") or "not-needed"
http_client = httpx.Client(trust_env=False, timeout=180)
client = OpenAI(base_url="http://127.0.0.1:8787/v1", api_key=api_key, http_client=http_client)

resp = client.chat.completions.create(
    model="shixiaowen",
    messages=[{"role": "user", "content": "1+1等于几？只回答数字。"}],
)
print("NONSTREAM:", repr(resp.choices[0].message.content))
print("MODEL:", resp.model)
print("USAGE:", resp.usage.total_tokens if resp.usage else None)

parts = []
for chunk in client.chat.completions.create(
    model="shixiaowen",
    messages=[{"role": "user", "content": "图书馆几点开门？"}],
    stream=True,
    stream_options={"include_usage": True},
):
    if chunk.choices:
        delta = chunk.choices[0].delta
        if delta.content:
            parts.append(delta.content)
text = "".join(parts)
print("STREAM_LEN:", len(text))
print("STREAM_HEAD:", repr(text[:120]))
