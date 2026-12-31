from app import extract_json_answer, ThinkFilter, UpstreamError, build_messages, resolve_model

obj = {"e":0,"d":{"answer":"","ext":{"runtime_node_output":[
    {"node_key":"25","output":{"answer":"青松六号"}},
    {"node_key":"13","output":{"answer":"3"}}]}}}
print("json node25:", extract_json_answer(obj)[0])

obj2 = {"e":0,"d":{"answer":"直接答案","ext":{}}}
print("json answer:", extract_json_answer(obj2)[0])

try:
    extract_json_answer({"e":1,"d":[],"m":"compose_id不能为空"})
    print("ERROR: expected exception")
except UpstreamError as e:
    print("json error mapped:", e.status_code, e.message)

f = ThinkFilter()
print("think parts:", f.feed("<thi"), f.feed("nk>abc</th"), f.feed("ink>hello"), f.flush())

content, history, images = build_messages([
    {"role":"system","content":"只回答数字"},
    {"role":"user","content":"问题1"},
    {"role":"assistant","content":"答1"},
    {"role":"user","content":"问题2"},
])
print("content:", content)
print("history:", history)
print("model:", resolve_model("app:3"), resolve_model("nope"))
