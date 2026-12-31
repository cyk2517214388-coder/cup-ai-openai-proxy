import json, os, httpx

api_key = os.getenv("PROXY_API_KEY", "")
headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
client = httpx.Client(base_url="http://127.0.0.1:8787", headers=headers, trust_env=False, timeout=180)

r = client.post("/v1/chat/completions", json={
    "model": "shixiaowen",
    "messages": [
        {"role": "system", "content": "只回答数字，不要解释。"},
        {"role": "user", "content": "3+4等于几？"},
    ],
    "stream": False,
})
print("SYSTEM:", r.status_code, json.dumps(r.json(), ensure_ascii=False)[:700])

r = client.post("/v1/chat/completions", json={
    "model": "shixiaowen",
    "messages": [
        {"role": "user", "content": "记住：我的数字是 7。回答“已记住”。"},
        {"role": "assistant", "content": "已记住。"},
        {"role": "user", "content": "我的数字是多少？只回答数字。"},
    ],
    "stream": False,
})
print("HISTORY:", r.status_code, json.dumps(r.json(), ensure_ascii=False)[:1100])

r = client.post("/v1/chat/completions", json={"model": "shixiaowen", "messages": []})
print("BAD:", r.status_code, r.text[:300])
