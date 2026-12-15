"""Sinh một snapshot CSV với đồng hồ và bộ sinh số riêng, không phụ thuộc máy."""
import csv
import hashlib
import io
import random
from datetime import datetime, timedelta, timezone
from ops import sql


def snapshot(seed):
    rng = random.Random(seed)
    areas = ["Hà Nội", "Hải Phòng", "Đà Nẵng", "Huế", "Khánh Hòa", "TP.HCM", "Cần Thơ", "Đồng Nai"]
    first = "An Minh Việt Tân Phú Ánh Hòa Đại Nam Gia Thành Trung Thiên Đông Hoàng Long".split()
    last = "Phát Thịnh Bình Tâm Lộc Việt Kim Đức Dương Khang Sơn Hải Hưng Thanh Quang".split()
    names = rng.sample([a + " " + b for a in first for b in last if a != b], 200)
    caps = {"sme": 400, "mid": 2000, "enterprise": 10000}
    tables = {"crm.accounts": [], "erp.orders": [], "erp.credit_requests": []}
    accounts = tables["crm.accounts"]

    def when():
        return (datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=rng.randrange(360000))).isoformat()

    for i, name in enumerate(names):
        segment = rng.choice(list(caps))
        accounts.append((f"C-{1001+i}", "Công ty TNHH " + name, areas[i % 8], segment,
                         rng.choice(["active"] * 8 + ["paused", "pending"]),
                         rng.randint(30, caps[segment]) * 10**6, when()))
    for i in range(2000):
        tables["erp.orders"].append((f"O-{20001+i}", rng.choice(accounts)[0], rng.randint(1, 250) * 10**6,
                                     rng.choice(["paid", "confirmed", "draft"]), when()))
    for i in range(300):
        account = rng.choice(accounts)
        tables["erp.credit_requests"].append((f"R-{30001+i}", account[0],
            rng.randint(1, min(5000, caps[account[3]])) * 10**6,
            rng.choice(["Mở văn phòng", "Mua máy in", "Mở rộng đại lý"]),
            rng.choice(["submitted", "approved", "rejected"]), f"seed-{seed}-{i:04}", when()))
    buf = io.StringIO()
    for table, rows in tables.items():
        buf.write(f"COPY {table} FROM STDIN CSV;\n")
        csv.writer(buf, lineterminator="\n").writerows(rows)
        buf.write("\\.\n")
    return buf.getvalue()


def load_seed(seed):
    if sql("SELECT EXISTS(SELECT 1 FROM crm.accounts)") == "t":
        return
    rows = snapshot(seed)
    assert rows == snapshot(seed)
    sql("BEGIN;\n" + rows + "COMMIT;")
    print("seed", seed, "sha256", hashlib.sha256(rows.encode()).hexdigest())
