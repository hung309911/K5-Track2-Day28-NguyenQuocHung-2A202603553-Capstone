"""Kiểm tra bổ sung ngoài 10 ca hội thoại. Không ghi khóa hay mật khẩu."""
import hashlib
import json
import subprocess
import uuid
from pathlib import Path
from urllib.parse import quote
from ops import api, dc, sql, wait_for, pipeline
from checks import begin, log, jwt, chat, env, tool, lf, docs, snapshot, auth_header, spend, resume


def direct(port, method, role, params):
    return api(port, "/mcp", {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
               jwt(role), headers={"Accept": "application/json, text/event-stream"})["result"]


def prom(query):
    return api(106, "/api/v1/query?query=" + quote(query, safe=""))["data"]["result"]


def verify():
    begin("cp1-core.txt")
    assert sql("SHOW wal_level") == "logical"
    assert sql("SELECT extname FROM pg_extension WHERE extname='vector'") == "vector"
    log("wal_level=logical, vector", sql("select extversion from pg_extension where extname='vector'"))
    log("MinIO", dc("exec", "-T", "pipeline", "python", "-c",
        'from pipeline import s3;print(sorted(b["Name"] for b in s3.list_buckets()["Buckets"]))', capture=True).decode().strip())
    api(107, "/collections", expected=401)
    log("Qdrant no key: 401")
    log("LiteLLM", api(108, "/health/liveliness"))
    api(108, "/v1/models", token="invalid", expected=401)
    log("Invalid LiteLLM key: 401")
    assert "litellm_" in api(108, "/metrics/")
    n = len(api(108, "/v1/embeddings", {"model": "embed", "input": ["Hạn mức"]},
                env["PIPELINE_KEY"])["data"][0]["embedding"])
    assert n == 384
    log("embed dimensions", n)
    result = api(108, "/v1/chat/completions", {"model": "llm", "max_tokens": 180,
                 "messages": [{"role": "user", "content": "Trả lời ngắn bằng tiếng Việt. 2+3 bằng mấy?"}]}, env["AGENT_KEY"])
    log("llm", result["choices"][0]["message"]["content"][:80], "tokens", result["usage"]["total_tokens"])

    begin("cp2-cdc.txt")
    seed = int(env["SEED"])
    sums = [hashlib.sha256(snapshot(seed).encode()).hexdigest() for _ in range(2)]
    assert sums[0] == sums[1] and snapshot(seed) != snapshot(seed + 1)
    log("seed", seed, "sha256 x2", sums)
    status = api(115, "/connectors/vin-source/status")
    assert status["connector"]["state"] == status["tasks"][0]["state"] == "RUNNING"
    log("Debezium RUNNING", api(115, "/connectors/vin-source/topics"))
    log("Kafka offsets", dc("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "kafka:9092", "--topic", r"vin\..*", capture=True).decode().strip())
    log("Airflow", sql("select dag_id,state,count(*) from dag_run group by dag_id,state", "airflow"))
    log("accounts,orders,requests", sql("select (select count(*) from crm.accounts),"
                                      "(select count(*) from erp.orders),(select count(*) from erp.credit_requests)"))

    begin("cp3-lakehouse.txt")
    tables = api(116, "/tables", token=env["PIPELINE_TOKEN"])
    assert tables["silver/accounts"]["rows"] >= 200 and tables["silver/documents"]["rows"] >= 40
    log(tables)
    pub = api(116, "/publication", token=env["PIPELINE_TOKEN"])
    assert sql("SELECT count(*) FROM serving.account_features WHERE gold_version=" + str(pub["gold_version"])) == str(
        tables["gold/account_facts"]["rows"])
    log("publication", pub)
    events = api(116, "/lineage/events?limit=3", token=env["PIPELINE_TOKEN"])
    for e in events:
        log(e["eventTime"], e["job"]["name"], e["eventType"], e["outputs"][0]["facets"]["outputStatistics"])
    found = tool("search_documents", query="Ai được phê duyệt hạn mức tín dụng?", top_k=3)["documents"]
    log("Search", [d["title"] for d in found])
    assert found and found[0]["category"] == "credit"

    begin("cp4-permissions.txt")
    for port in (112, 113, 114):
        log(port, [t["name"] for t in direct(port, "tools/list", "analyst", {})["tools"]])
    api(101, "/tools/call", dict(tool="read_erp", args={}), jwt("viewer"), expected=403)
    assert direct(112, "tools/call", "viewer", dict(name="read_erp", arguments={}))["isError"]
    log("read_erp / viewer: 403 backend, MCP isError=true")
    for role in ("viewer", "analyst", "admin"):
        for level in ("viewer", "analyst", "admin"):
            doc = next(d for d in docs if d["min_role"] == level)
            visible = bool(tool("get_document", role, doc_id=doc["id"])["documents"])
            levels = ["viewer", "analyst", "admin"]
            assert visible == (levels.index(level) <= levels.index(role))
            log("get_document", role, level, visible)
    api(111, "/", {"jsonrpc": "2.0", "method": "message/send", "id": 1}, expected=401)
    log("A2A unauthenticated POST: 401, public card", api(111, "/.well-known/agent-card.json")["skills"])
    api(101, "/tools/call", dict(tool="create_credit_request", args={}), jwt("analyst"), expected=403)
    log("Direct write without approval: 403")

    begin("cp5-agent.txt")
    log("sandbox", api(101, "/sandbox/probe", token=jwt("analyst")))
    r = tool("run_python", code="import os; print(os.getuid()); open('/blocked','w')")
    assert r["exit_code"] and "65534" in r["stdout"]
    log("filesystem check: uid", r["stdout"].strip(), "exit", r["exit_code"], r["stderr"].splitlines()[-1])
    r = tool("run_python", code="import socket; socket.create_connection(('example.org',443),timeout=1)")
    assert r["exit_code"] != 0
    log("network check", r["stderr"].splitlines()[-1])
    customer = sql("SELECT id FROM crm.accounts ORDER BY id LIMIT 1")
    res = chat(f"Tra CRM khách {customer}", tools=["read_crm"])
    trace_id = res["trace_id"]

    begin("cp6-observability.txt")
    def targets():
        items = api(106, "/api/v1/targets")["data"]["activeTargets"]
        return items if sum(t["health"] == "up" for t in items) == 10 else None
    log("Prometheus", {t["labels"]["job"]: t["health"] for t in wait_for(targets, "targets", 90)})
    rules = api(106, "/api/v1/rules")["data"]["groups"][0]["rules"]
    log("SLO", {r["name"]: r["health"] for r in rules})
    body = api(105, "/api/dashboards/uid/vin-day28", headers=auth_header("admin", env["GRAFANA_PASSWORD"]))
    panels = body["dashboard"]["panels"]
    assert len(panels) >= 12
    log("Grafana", len(panels), "panels")
    def with_spans():
        result = lf("traces/" + trace_id)
        names = [item["name"] for item in result.get("observations", [])]
        if result.get("sessionId") == "analyst:" + res["thread_id"] and "TOOL read_crm" in names and "CHAT" in names:
            return result
    trace = wait_for(with_spans, "trace và đủ span", 90)
    obs = [o["name"] for o in trace["observations"]]
    assert any(x.startswith("TOOL ") for x in obs)
    log(trace["name"], trace["sessionId"], trace["id"], obs)
    log("LiteLLM cumulative USD", spend())

    begin("cp7-status.txt")
    wait_for(lambda: len(dc("ps", "--status", "running", "-q", capture=True).splitlines()) == 22,
             "22 dịch vụ thường trực", 60)
    log(subprocess.check_output(["docker", "info", "--format",
        "{{.ServerVersion}} {{.Architecture}} RAM bytes={{.MemTotal}} CPU={{.NCPU}}"]).decode())
    log(dc("ps", "--format", "{{.Service}} {{.Status}}", capture=True).decode())
    names = dc("ps", "-q", capture=True).decode().splitlines()
    assert len(names) == 22
    log(subprocess.check_output(["docker", "stats", "--no-stream", "--format", "{{.Name}} | {{.MemUsage}}", *names]).decode())
    log("PASS: checkpoints verified. Run make test separately.")


def demo():
    begin("demo.txt")
    cid, old = sql("SELECT id,credit_vnd FROM crm.accounts WHERE credit_vnd>1000000 ORDER BY id LIMIT 1").split("|")
    def update(value):
        before = api(116, "/publication", token=env["PIPELINE_TOKEN"])["gold_version"]
        sql(f"UPDATE crm.accounts SET credit_vnd={value},updated_at=now() WHERE id='{cid}'")
        def ready():
            result = api(116, "/facts/" + cid, token=env["PIPELINE_TOKEN"])
            return result if result["credit_vnd"] == value and result["gold_version"] > before else None
        log("Gold", before, "->", wait_for(ready, "Airflow và Gold", 300))

    try:
        update(int(old) - 1000000)
        chat(f"Rà soát khách {cid}: hạn mức, đơn hàng, doanh thu và chính sách.")
        r = chat(f"Tạo đề xuất nâng hạn mức 1000000 VND cho {cid}, lý do bổ sung thiết bị")
        log("Đề xuất", r["interrupt"])
        answer = input("Nhập DUYET để gửi vào ERP thử nghiệm, Enter để từ chối: ")
        final = resume(r["thread_id"], answer.strip() == "DUYET")
        log("Trace http://127.0.0.1:28109/project/day28/traces/" + final["trace_id"])
    finally:
        update(int(old))
