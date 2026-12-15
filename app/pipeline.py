import hashlib
import json
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
import psycopg
import pyarrow as pa
import yaml
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, TopicPartition, KafkaError
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError
from fastapi import HTTPException, Query
from prometheus_client import Counter, Gauge
from pydantic import BaseModel
from common import basic, env, embed, qdrant

app = basic("Lakehouse", "PIPELINE_TOKEN")
steps = Counter("day28_pipeline_steps", "Steps", ["step", "outcome"])
version = Gauge("day28_pipeline_gold_version", "Published Delta version")
published = Gauge("day28_pipeline_published_seconds", "Publication timestamp")
delay = Gauge("day28_pipeline_cdc_delay_seconds", "Seconds since last source change at publication")
failures = Counter("day28_pipeline_contract_failure", "Bad CDC or Silver")
lock = threading.RLock()
options = {"AWS_ACCESS_KEY_ID": "lakeadmin", "AWS_SECRET_ACCESS_KEY": env("MINIO_ROOT_PASSWORD"),
           "AWS_ENDPOINT_URL": "http://minio:9000", "AWS_REGION": "us-east-1",
           "AWS_ALLOW_HTTP": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true"}
s3 = boto3.client("s3", endpoint_url=options["AWS_ENDPOINT_URL"], region_name="us-east-1",
                  aws_access_key_id="lakeadmin", aws_secret_access_key=env("MINIO_ROOT_PASSWORD"))
topics = {"vin.crm.accounts": "C", "vin.erp.orders": "O", "vin.erp.credit_requests": "R"}
tables = [t.split(".")[-1] for t in topics]
cdc = "bronze/cdc"
facts = "gold/account_facts"
regions = "gold/region_summary"
manifest = "manifests/latest.json"
contract = yaml.safe_load(Path("/data/contract.yaml").read_text())["checks"]


def put(key, data):
    s3.put_object(Bucket="lake", Key=key, Body=json.dumps(data, ensure_ascii=False).encode(),
                  ContentType="application/json")


def get(key):
    try:
        return json.loads(s3.get_object(Bucket="lake", Key=key)["Body"].read())
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NoSuchKey":
            raise
        return {}


def gauges(m):
    if m:
        version.set(m["gold_version"])
        published.set(m["published_seconds"])
        delay.set(m["cdc_delay"])


@app.on_event("startup")
def init():
    # Tạo chuỗi 0 ngay lúc khởi động để Prometheus tính được lần lỗi đầu tiên.
    for name in functions:
        for outcome in ("ok", "error"):
            steps.labels(name, outcome)
    existing = {x["Name"] for x in s3.list_buckets()["Buckets"]}
    for bucket in {"lake", "langfuse", "artifacts"} - existing:
        s3.create_bucket(Bucket=bucket)
    gauges(get(manifest))


def delta(name, v=None):
    return DeltaTable("s3://lake/" + name, version=v, storage_options=options)


def ver(name):
    try:
        return delta(name).version()
    except TableNotFoundError:
        return -1


def save(name, rows, append=False):
    table = rows if isinstance(rows, pa.Table) else pa.Table.from_pylist(rows)
    write_deltalake("s3://lake/" + name, table, mode="append" if append else "overwrite",
                    storage_options=options)
    return table.num_rows


def read(name, v=None):
    return delta(name, v).to_pyarrow_table()


def quarantine(data):
    failures.inc()
    put(f"quarantine/{uuid.uuid4()}.json", data)


def bronze():
    offsets = {}
    existing = ver(cdc)
    if existing >= 0:
        for row in read(cdc).select(["topic", "offset_id"]).to_pylist():
            t = row["topic"]
            offsets[t] = max(offsets.get(t, -1), row["offset_id"])
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "day28-lake",
                         "enable.auto.commit": False, "enable.partition.eof": True,
                         "allow.auto.create.topics": False})
    batch = []
    try:
        available = consumer.list_topics(timeout=8).topics
        for topic, prefix in topics.items():
            if topic not in available:
                continue
            part = TopicPartition(topic, 0)
            low, end = consumer.get_watermark_offsets(part, timeout=8)
            start = offsets.get(topic, low - 1) + 1
            if start < low:
                raise RuntimeError("Kafka đã hết thời gian lưu trước offset cần đọc")
            if start >= end:
                continue
            consumer.assign([TopicPartition(topic, 0, start)])
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and len(batch) < 20000:
                msg = consumer.poll(1)
                if not msg:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        break
                    raise RuntimeError("Không đọc được Kafka")
                if msg.offset() >= end:
                    break
                if msg.value():
                    try:
                        key = json.loads(msg.key())["id"]
                        event = json.loads(msg.value())
                        op = event["op"]
                        after = event.get("after")
                        if (op not in ("r", "c", "u", "d") or not re.fullmatch(prefix + r"-\d+", key)
                                or (op != "d" and (not after or after["id"] != key))):
                            raise ValueError()
                        batch.append(dict(topic=topic, offset_id=msg.offset(), key_id=key, op=op,
                                          after_json=json.dumps(after), source_ms=int(event["source"]["ts_ms"])))
                        offsets[topic] = msg.offset()
                    except (ValueError, KeyError, TypeError):
                        quarantine({"topic": topic, "offset": msg.offset(), "error": "invalid envelope"})
                if msg.offset() + 1 == end:
                    break
    finally:
        consumer.close()
    if batch:
        save(cdc, batch, append=True)
    ready = set(offsets) == set(topics)
    pending = ready and get(manifest).get("source_version") != ver(cdc)
    return {"rows": len(batch), "changed": bool(batch) or pending, "ready": ready}


def silver():
    source = ver(cdc)
    if source < 0:
        raise HTTPException(409, "Chưa có CDC")
    if get("state/silver.json").get("source") == source:
        return {"changed": False}
    db = duckdb.connect(config={"threads": 2})
    db.register("events", read(cdc))
    count = 0
    for topic, table in zip(topics, tables):
        result = db.execute("""
            SELECT after_json FROM events WHERE topic=?
            QUALIFY row_number() OVER (PARTITION BY key_id ORDER BY offset_id DESC)=1 AND op!='d'
        """, [topic]).fetchall()
        rows = [json.loads(row[0]) for row in result]
        if not rows and ver("silver/" + table) >= 0:
            rows = read("silver/" + table).slice(0, 0)
        count += save("silver/" + table, rows)
    put("state/silver.json", {"source": source})
    return {"rows": count}


def docs_bronze():
    payload = Path("/data/documents.json").read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    name = "bronze/documents"
    if ver(name) < 0 or digest not in read(name)["revision"].to_pylist():
        save(name, [{"revision": digest, "body": payload.decode()}], append=True)
    put("state/input.json", {"revision": digest})
    return {"changed": get("state/embed.json").get("revision") != digest, "rows": len(json.loads(payload))}


def docs_silver():
    rev = get("state/input.json")
    if get("state/docs.json") == rev:
        return {"changed": False}
    docs = next(json.loads(r["body"]) for r in read("bronze/documents").to_pylist()
                if r["revision"] == rev["revision"])
    cols = ["id", "title", "category", "min_role", "content"]
    n = save("silver/documents", pa.Table.from_pylist([{k: r.get(k) for k in cols} for r in docs],
                                                      schema=pa.schema([(k, pa.string()) for k in cols])))
    put("state/docs.json", rev)
    return {"rows": n}


def source_state(docs):
    return {"versions": {n: ver("silver/" + n) for n in (["documents"] if docs else tables)},
            **get("state/docs.json" if docs else "state/silver.json")}


def check(docs=False):
    state = source_state(docs)
    db = duckdb.connect(config={"threads": 2})
    report = []
    for table in state["versions"]:
        db.register(table, read("silver/" + table))
        for query in contract[table]:
            report.append({"sql": query, "invalid": db.execute(query).fetchone()[0]})
    errors = [x for x in report if x["invalid"]]
    put(f"contracts/{uuid.uuid4()}.json", {"state": state, "checks": report})
    if errors:
        quarantine({"state": state, "failed": errors})
        raise HTTPException(422, {"failed": errors})
    put("state/docs_ok.json" if docs else "state/ok.json", state)
    return {"checks": len(report), "rows": len(report)}


def approved(docs=False):
    current = source_state(docs)
    if current != get("state/docs_ok.json" if docs else "state/ok.json") or (
            not docs and current.get("source") != ver(cdc)):
        raise HTTPException(409, "Phiên bản chưa qua hợp đồng")
    return current


def docs_embed():
    state = approved(True)
    if not qdrant("GET", missing=True):
        qdrant("PUT", body={"vectors": {"size": 384, "distance": "Cosine"}})
        for field in ["doc_id", "category", "min_role"]:
            qdrant("PUT", "/index?wait=true", {"field_name": field, "field_schema": "keyword"})
    elif get("state/embed.json") == state:
        return {"changed": False}
    docs = read("silver/documents").to_pylist()
    ids = []
    for i in range(0, len(docs), 16):
        group = docs[i:i + 16]
        vectors = embed([d["title"] + ". " + d["content"] for d in group])
        points = []
        for doc, v in zip(group, vectors):
            key = int(hashlib.sha256(doc["id"].encode()).hexdigest()[:15], 16)
            ids.append(key)
            points.append({"id": key, "vector": v, "payload": {**doc, "doc_id": doc["id"]}})
        qdrant("PUT", "/points?wait=true", {"points": points})
    qdrant("POST", "/points/delete?wait=true", {"filter": {"must_not": [{"has_id": ids}]}})
    put("state/embed.json", state)
    return {"rows": len(ids)}


def gold():
    state = approved()
    if get("state/candidate.json").get("state") == state:
        return {"changed": False}
    db = duckdb.connect(config={"threads": 2})
    for table in tables:
        db.register(table, read("silver/" + table))
    result = db.execute("""
        WITH o AS (SELECT account_id, count(*) AS n, sum(amount_vnd)::bigint AS total FROM orders
                   WHERE status IN ('confirmed','paid') GROUP BY account_id),
             r AS (SELECT account_id, count(*) AS n FROM credit_requests
                   WHERE status='submitted' GROUP BY account_id)
        SELECT a.id account_id, a.display_name, a.region, a.segment, a.credit_vnd,
               coalesce(o.n,0) confirmed_orders, coalesce(o.total,0) confirmed_total_vnd,
               coalesce(r.n,0) open_requests
        FROM accounts a LEFT JOIN o ON o.account_id=a.id LEFT JOIN r ON r.account_id=a.id
        ORDER BY a.id""").fetch_arrow_table()
    db.register("facts", result)
    summary = db.execute("""SELECT region, count(*) accounts, sum(confirmed_orders)::bigint confirmed_orders,
                         sum(confirmed_total_vnd)::bigint confirmed_total_vnd, sum(open_requests)::bigint open_requests
                         FROM facts GROUP BY region ORDER BY region""").fetch_arrow_table()
    n = save(facts, result)
    save(regions, summary)
    put("state/candidate.json", {"state": state, "gold_version": ver(facts), "region_version": ver(regions)})
    return {"rows": n, "gold_version": ver(facts)}


def publish():
    state = approved()
    candidate = get("state/candidate.json")
    if candidate.get("state") != state:
        raise HTTPException(409, "Cần tạo Gold cho phiên bản này")
    v = candidate["gold_version"]
    if get(manifest).get("gold_version") == v:
        return {"changed": False, "gold_version": v}
    rows = read(facts, v).to_pylist()
    with psycopg.connect(host="postgres", dbname="capstone", user="ingest",
                         password=env("INGEST_DB_PASSWORD")) as db, db.cursor() as cur:
        cur.execute("CREATE TEMP TABLE next_features (LIKE serving.account_features)")
        cur.executemany("INSERT INTO next_features VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        [(*r.values(), v) for r in rows])
        cur.execute("DELETE FROM serving.account_features WHERE account_id NOT IN (SELECT account_id FROM next_features)")
        cur.execute("""INSERT INTO serving.account_features SELECT * FROM next_features ON CONFLICT(account_id)
            DO UPDATE SET display_name=excluded.display_name,region=excluded.region,segment=excluded.segment,
            credit_vnd=excluded.credit_vnd,confirmed_orders=excluded.confirmed_orders,
            confirmed_total_vnd=excluded.confirmed_total_vnd,open_requests=excluded.open_requests,
            gold_version=excluded.gold_version""")
    now = time.time()
    m = {**candidate, "published_at": datetime.now(timezone.utc).isoformat(),
         "source_version": state["source"], "published_seconds": now,
         "cdc_delay": max(0, now - max(read(cdc)["source_ms"].to_pylist()) / 1000)}
    put(manifest, m)
    gauges(m)
    return {"rows": len(rows), **m}


class Run(BaseModel):
    airflow_run_id: str


functions = {"bronze": bronze, "silver": silver, "contract": check, "gold": gold, "publish": publish,
             "docs_bronze": docs_bronze, "docs_silver": docs_silver, "docs_contract": lambda: check(True),
             "docs_embed": docs_embed}


@app.post("/steps/{step}")
def execute(step: str, run: Run):
    if step not in functions:
        raise HTTPException(404)
    uid = str(uuid.uuid4())

    def event(kind, rows=0):
        now = datetime.now(timezone.utc)
        put(f"lineage/{now:%Y%m%d}/{time.time_ns()}-{uid}.json", {
            "eventType": kind, "eventTime": now.isoformat(), "run": {"runId": uid},
            "airflow_run_id": run.airflow_run_id, "job": {"namespace": "day28", "name": step},
            "producer": "https://github.com/hung309911", "inputs": [],
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent",
            "outputs": [{"namespace": "s3://lake", "name": step,
                         "facets": {"outputStatistics": {"rowCount": rows}}}]})
    with lock:
        event("START")
        try:
            result = functions[step]()
            event("COMPLETE", result.get("rows", 0))
            steps.labels(step, "ok").inc()
            return {"changed": True, **result}
        except Exception:
            event("FAIL")
            steps.labels(step, "error").inc()
            raise


@app.get("/publication")
def publication():
    return get(manifest)


@app.get("/facts/{account_id}")
def account(account_id: str):
    m = publication()
    for row in read(facts, m["gold_version"]).to_pylist():
        if row["account_id"] == account_id:
            return {**row, "gold_version": m["gold_version"]}
    raise HTTPException(404, "Không có khách hàng trong Gold")


@app.get("/gold/{view}")
def summary(view: str):
    m = publication()
    if view not in ("account_facts", "region_summary"):
        raise HTTPException(404)
    return {"gold_version": m["gold_version"], "rows": read("gold/" + view, m[
        "gold_version" if view == "account_facts" else "region_version"]).to_pylist()}


@app.get("/tables")
def stats():
    names = [cdc, "bronze/documents", *["silver/" + x for x in tables + ["documents"]], facts, regions]
    return {n: {"version": ver(n), "rows": read(n).num_rows} for n in names if ver(n) >= 0}


@app.get("/lineage/events")
def lineage(limit: int = Query(5, ge=1, le=100)):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix="lineage/")
    keys = [obj["Key"] for page in pages for obj in page.get("Contents", [])]
    return [get(key) for key in reversed(sorted(keys)[-limit:])]
