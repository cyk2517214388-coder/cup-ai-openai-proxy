"""离线测试入口：要求至少 8 个用例，任何断言失败或收集为空都退出非零。"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

suite = unittest.TestLoader().discover(str(ROOT / "tests"), pattern="test_*.py")
count = suite.countTestCases()
print(f"collected_tests={count}")
if count < 8:
    raise SystemExit(f"expected at least 8 offline tests, collected {count}")

result = unittest.TextTestRunner(verbosity=2).run(suite)
raise SystemExit(0 if result.wasSuccessful() else 1)
