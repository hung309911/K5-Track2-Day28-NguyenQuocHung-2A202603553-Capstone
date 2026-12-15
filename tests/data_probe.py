"""Chạy riêng lúc không có writer khác. Chỉ thay đổi một khách tạm thời."""
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops import api, sql, pipeline, read_env, wait_for

token = read_env()["PIPELINE_TOKEN"]
uid = uuid.uuid4().hex
customer = "C-" + str(int(uid[:10], 16))
logfile = Path("evidence/cp3-data.txt")


def log(*args):
    line = " ".join(map(str, args))
    print(line, flush=True)
    with logfile.open("a", encoding="utf8") as f:
        f.write(line + "\n")


def fetch(path):
    return api(116, "/" + path, token=token)


def step(name):
    return pipeline(name, uid)


def cycle():
    wait_for(lambda: step("bronze")["rows"] > 0, "CDC", 60)
    step("silver")


def publish():
    result = step("contract")
    step("gold")
    v = step("publish")["gold_version"]
    log("contract checks", result["checks"], "published gold_version", v)
    return v


def probe():
    log(datetime.now(timezone.utc).isoformat(), "run", uid)
    log("initial", fetch("tables"))
    try:
        sql(f"INSERT INTO crm.accounts VALUES ('{customer}','Khách thử CDC','Hà Nội','sme','active',80000000,now())")
        cycle()
        v = publish()
        assert fetch("facts/" + customer)["credit_vnd"] == 80000000
        before = fetch("tables")["bronze/cdc"]
        for _ in range(2):
            assert step("bronze")["changed"] is False
        assert before == fetch("tables")["bronze/cdc"]
        log("replay twice unchanged", before)
        sql(f"UPDATE crm.accounts SET credit_vnd=401000000,updated_at=now() WHERE id='{customer}'")
        cycle()
        failed = api(116, "/steps/contract", {"airflow_run_id": uid}, token, expected=422)
        assert failed["detail"]["failed"]
        api(116, "/steps/gold", {"airflow_run_id": uid}, token, expected=409)
        assert fetch("publication")["gold_version"] == v
        assert fetch("facts/" + customer)["credit_vnd"] == 80000000
        log("HTTP 422", failed, "blocked Gold, version unchanged", v)
        assert any(event["eventType"] == "FAIL" for event in fetch("lineage/events?limit=10"))
        sql(f"UPDATE crm.accounts SET credit_vnd=90000000,updated_at=now() WHERE id='{customer}'")
        cycle()
        assert publish() > v
        log("corrected", fetch("facts/" + customer))
        assert fetch("facts/" + customer)["credit_vnd"] == 90000000
    finally:
        sql(f"DELETE FROM crm.accounts WHERE id='{customer}'")
        cycle()
        publish()
        api(116, "/facts/" + customer, token=token, expected=404)
        assert sql(f"SELECT count(*) FROM serving.account_features WHERE account_id='{customer}'") == "0"
        log("DELETE propagated to Gold (404) and serving (0)")
    log("PASS")


if __name__ == "__main__":
    probe()
