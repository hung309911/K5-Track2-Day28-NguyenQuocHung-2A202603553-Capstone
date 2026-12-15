"""Gián đoạn có chủ đích dịch vụ pipeline riêng của lab, luôn khởi động lại."""
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops import dc, start, wait_for
from checks import begin, log, api


def alert():
    rows = api(106, "/api/v1/alerts")["data"]["alerts"]
    return next((r["state"] for r in rows if r["labels"].get("alertname") == "ScrapeDown"
                 and r["labels"].get("job") == "pipeline"), None)


if __name__ == "__main__":
    begin("cp6-alert.txt")
    try:
        dc("stop", "pipeline")
        for state in ["pending", "firing"]:
            wait_for(lambda: alert() == state, state, 120)
            log(datetime.now(timezone.utc).isoformat(), "ScrapeDown pipeline", state)
    finally:
        start("pipeline")
    wait_for(lambda: alert() is None, "resolved", 100)
    log(datetime.now(timezone.utc).isoformat(), "ScrapeDown resolved")
