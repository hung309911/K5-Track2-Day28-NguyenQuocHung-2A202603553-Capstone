"""Kiểm tra các tệp dự kiến công khai, chỉ báo tên tệp vi phạm."""
from pathlib import Path
import subprocess
import re

root = Path(__file__).resolve().parents[1]
secrets = []
for name in (".env", ".llm.env"):
    p = root / name
    if p.is_file():
        for line in p.read_bytes().splitlines():
            key, _, value = line.partition(b"=")
            if len(value.strip()) >= 20 and key != b"LLM_MODEL":
                secrets.append(value.strip())
paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=root).decode().strip("\0").split("\0")
issues = []
for name in paths:
    path = root / name
    data = path.read_bytes()
    if (path.suffix in (".env", ".key", ".pem") or path.name in {".env", ".llm.env"}
            or any(s in data for s in secrets) or re.search(rb"(?:sk-(?:or-|proj-)|AQ\.|AIza)[\w.-]{25,}", data)):
        issues.append(name)
if issues:
    raise SystemExit("Kiểm tra lại: " + ", ".join(issues))
print("PASS", len(paths), "tracked files. No configured secrets or recognized provider keys.")
