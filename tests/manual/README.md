# 手工联调脚本

这些脚本会请求本地 `http://127.0.0.1:8787`，不参与自动测试。启动代理并设置 `PROXY_API_KEY` 后运行：

```powershell
$env:PROXY_API_KEY = "你的代理密钥"
python tests\manual\httpx_test.py
python tests\manual\sdk_test.py
```

离线回归测试使用仓库根目录下的：

```powershell
python -m unittest discover -s tests -p "test_*.py" -v
```
