"""Kích hoạt contract trên DAG định kỳ, chỉ chạy khi không có bài kiểm tra khác."""
import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from checks import begin, log, sql, api, env, wait_for, chat


def read(path):
    return api(116, "/" + path, token=env["PIPELINE_TOKEN"])


def tasks():
    return sql("""SELECT t.task_id, t.state, t.try_number FROM task_instance t
            WHERE t.dag_id='day28_cdc' AND t.run_id = (
                SELECT run_id FROM dag_run WHERE dag_id='day28_cdc' AND state='failed'
                AND start_date > '%s' ORDER BY start_date DESC LIMIT 1)
            ORDER BY t.task_id""" % start, "airflow")


def quarantine():
    return int(__import__("ops").dc("exec", "-T", "pipeline", "python", "-c",
        "from pipeline import s3; print(s3.list_objects_v2(Bucket='lake',Prefix='quarantine/')['KeyCount'])",
        capture=True))


def publication(amount):
    r = read("facts/" + cid)
    return r if r["credit_vnd"] == amount else None


if __name__ == "__main__":
    begin("cp3-airflow.txt")
    cid = "C-" + str(int(uuid.uuid4().hex[:11], 16))
    base = read("publication")["gold_version"]
    initial = quarantine()
    start = datetime.now(timezone.utc).isoformat()
    log("before", base, "quarantine", initial, "temporary account", cid)
    try:
        sql(f"INSERT INTO crm.accounts VALUES ('{cid}','Khách kiểm định','Huế','sme','active',401000000,now())")
        states = wait_for(tasks, "DAG contract fail", 260)
        log(states)
        assert "contract_check|failed|1" in states and "silver_to_gold|upstream_failed" in states
        assert read("publication")["gold_version"] == base
        assert quarantine() > initial
        log("Gold unchanged", base, "quarantine", quarantine())
        sql(f"UPDATE crm.accounts SET credit_vnd=100000000,updated_at=now() WHERE id='{cid}'")
        updated = wait_for(lambda: publication(100000000), "DAG recovery", 260)
        log("corrected", updated)
        assert updated["gold_version"] > base
        answer = chat(f"Cho biết hạn mức và doanh thu của {cid}", tools=["read_crm", "query_gold"])
        assert "100000000" in answer["answer"]
    finally:
        sql(f"DELETE FROM crm.accounts WHERE id='{cid}'")
        wait_for(lambda: api(116, "/facts/" + cid, token=env["PIPELINE_TOKEN"], expected=404), "DELETE", 260)
        log("deleted", cid, "Gold version", read("publication")["gold_version"])
