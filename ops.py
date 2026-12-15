"""Điều phối trên máy chủ, chỉ dùng thư viện chuẩn của Python."""
import base64
import hashlib
import json
import os
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
ENV = Path(".env")
DC = ["docker", "compose"]
HEAD = "http://127.0.0.1:28"


def read_env(path=ENV):
    return dict(line.strip().split("=", 1) for line in Path(path).read_text(encoding="utf8").splitlines()
                if line.strip() and not line.startswith("#") and "=" in line)


def init():
    if not ENV.exists():
        prefixes = {"LANGFUSE_PUBLIC_KEY": "pk-lf-", "LANGFUSE_SECRET_KEY": "sk-lf-"}
        with ENV.open("x", encoding="utf8") as f:
            ENV.chmod(0o600)
            for name, default in read_env(".env.example").items():
                prefix = prefixes.get(name, "sk-" if name.endswith("_KEY") else "")
                f.write(f"{name}={default or prefix + secrets.token_hex(32)}\n")
    if not Path(".llm.env").is_file():
        raise SystemExit("Hãy tạo .llm.env theo README trước khi chạy.")
    Path(".llm.env").chmod(0o600)
    if "DOCKER_GID" not in read_env():
        sock = Path("/var/run/docker.sock")
        with ENV.open("a") as f:
            f.write(f"DOCKER_GID={sock.stat().st_gid if sock.exists() else 0}\n")
    Path(".runtime").mkdir(exist_ok=True, mode=0o700)
    key = Path(".runtime/qdrant")
    key.write_text(read_env()["QDRANT_API_KEY"])
    key.chmod(0o644)  # Prometheus chạy dưới uid 65534, chỉ mount file này.


def models():
    base = ("https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2/"
            "resolve/e8f8c211226b894fcb81acc59f3b34ba3efd5f42/")
    Path("models").mkdir(exist_ok=True)
    for name, url, sha in [
        ("tokenizer.json", "tokenizer.json", "2c3387be76557bd40970cec13153b3bbf80407865484b209e655e5e4729076b8"),
        ("model.onnx", "onnx/model_quint8_avx2.onnx", "98a01d88b7de996cdea58c32ca71208c09968d143798814b2ea09d3439dc334f")]:
        p = Path("models") / name
        if p.is_file() and hashlib.file_digest(p.open("rb"), "sha256").hexdigest() == sha:
            continue
        tmp = p.with_suffix(".tmp")
        subprocess.run(["curl", "-fsSL", "--retry", "4", base + url, "-o", str(tmp)], check=True)
        if hashlib.file_digest(tmp.open("rb"), "sha256").hexdigest() != sha:
            raise SystemExit(f"Sai SHA256 {name}")
        tmp.replace(p)


def api(port, path, data=None, token=None, expected=200, headers=None, timeout=120):
    h = {"Content-Type": "application/json", **(headers or {})}
    if token:
        h["Authorization"] = "Bearer " + token
    req = urllib.request.Request(HEAD + str(port) + path, None if data is None else json.dumps(data).encode(), h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            code, raw = res.status, res.read()
    except urllib.error.HTTPError as e:
        code, raw = e.code, e.read()
    if code != expected:
        raise RuntimeError(f"{port} {path.split('?')[0]} HTTP {code}, cần {expected}")
    try:
        return json.loads(raw)
    except ValueError:
        return raw.decode()


def wait_for(fn, desc, seconds=300):
    end = time.monotonic() + seconds
    while True:
        try:
            value = fn()
            if value:
                return value
        except Exception:
            pass
        if time.monotonic() > end:
            raise RuntimeError("Quá hạn chờ " + desc)
        time.sleep(3)


def dc(*args, capture=False, **kw):
    return subprocess.run(DC + list(args), check=True, stdout=subprocess.PIPE if capture else None, **kw).stdout


def sql(query, db="capstone"):
    return dc("exec", "-T", "postgres", "psql", "-XqAt", "-U", "postgres", "-d", db, "-v",
              "ON_ERROR_STOP=1", capture=True, input=query.encode()).decode().strip()


def start(names):
    print("Khởi động", names, flush=True)
    dc("up", "-d", "--wait", "--wait-timeout", "480", *names.split())


def keys():
    env = read_env()
    master = env["LITELLM_MASTER_KEY"]
    for who, budget in [("AGENT", 0.65), ("RESEARCH", 0.15), ("PIPELINE", 0.01), ("KNOWLEDGE", 0.01)]:
        value = env[who + "_KEY"]
        try:
            api(108, "/key/info", token=value)
        except RuntimeError:
            models_allowed = ["embed"] if who in ("PIPELINE", "KNOWLEDGE") else ["llm"]
            api(108, "/key/generate", {"key": value, "key_alias": who.lower(),
                                       "max_budget": budget, "models": models_allowed}, master)


def pipeline(step, run):
    return api(116, "/steps/" + step, {"airflow_run_id": run}, read_env()["PIPELINE_TOKEN"])


def up():
    init()
    models()
    dc("build", "agent-api", "pipeline", "vllm-embedding")
    subprocess.run(["docker", "pull", "python:3.12-slim-bookworm"], check=True)
    start("postgres kafka minio qdrant vllm-embedding")
    wait_for(lambda: api(103, "/minio/health/live") == "", "MinIO")
    from seed import load_seed
    load_seed(int(os.getenv("SEED", read_env()["SEED"])))
    start("connect pipeline")
    dc("run", "--rm", "register-cdc")
    wait_for(lambda: api(115, "/connectors/vin-source/status")["tasks"][0]["state"] == "RUNNING", "Debezium")
    start("redis clickhouse")
    start("langfuse-web")
    wait_for(lambda: api(109, "/api/public/health", timeout=10)["status"].lower() == "ok",
             "Langfuse qua cổng công bố", 120)
    start("langfuse-worker litellm")
    keys()
    run = "bootstrap-" + str(time.time_ns())
    for step in ["docs_bronze", "docs_silver", "docs_contract", "docs_embed"]:
        pipeline(step, run)
    wait_for(lambda: pipeline("bronze", run)["ready"], "snapshot", 360)
    # Một topic có thể xuất hiện trước khi snapshot cuối cùng ghi xong.
    wait_for(lambda: pipeline("bronze", run)["rows"] == 0, "hết lô CDC ban đầu", 360)
    for step in ["silver", "contract", "gold", "publish"]:
        pipeline(step, run)
    start("airflow")
    start("scheduler mcp-data mcp-actions mcp-knowledge research-agent sandbox-runner agent-api")
    start("prometheus grafana")
    wait_for(lambda: sum(t["health"] == "up" for t in api(106, "/api/v1/targets")["data"]["activeTargets"]) == 10,
             "10 mục tiêu Prometheus", 180)
    print("Sẵn sàng tại http://127.0.0.1:28101/")


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd in ("init", "up", "models"):
        globals()[cmd]()
    elif cmd in ("verify", "test", "demo"):
        from checks import run
        run(cmd)
    else:
        dc("ps" if cmd == "status" else "stop")
