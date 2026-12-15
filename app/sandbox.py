import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError
import docker
from pydantic import BaseModel, Field
from prometheus_client import Counter
from common import basic

app = basic("Sandbox", "SANDBOX_TOKEN")
runs = Counter("day28_sandbox_runs", "Sandbox outcomes", ["outcome"])
client = docker.from_env()
runtime = "runsc" if "runsc" in client.info()["Runtimes"] else "runc"


class Script(BaseModel):
    code: str = Field(min_length=1, max_length=8000)


@app.get("/probe")
def probe():
    return {"kernel": client.info()["KernelVersion"], "runtime": runtime}


@app.post("/run")
def run(body: Script):
    start = time.monotonic()
    container = client.containers.create("python:3.12-slim-bookworm", ["python", "-I", "-c", body.code],
        runtime=runtime, user="65534:65534", network_mode="none", read_only=True, cap_drop=["ALL"],
        security_opt=["no-new-privileges:true"], pids_limit=32, mem_limit="128m", memswap_limit="128m",
        nano_cpus=500_000_000, tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"},
        log_config=docker.types.LogConfig(type="json-file", config={"max-size": "128k", "max-file": "1"}))
    timed_out = False
    try:
        container.start()
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(container.wait)
            try:
                future.result(timeout=10)
            except TimeoutError:
                container.kill()
                timed_out = True
        container.reload()
        state = container.attrs["State"]
        runs.labels("timeout" if timed_out else "error" if state["ExitCode"] else "ok").inc()
        return {"exit_code": state["ExitCode"], "timed_out": timed_out,
                "stdout": container.logs(stderr=False)[:4000].decode(errors="replace"),
                "stderr": container.logs(stdout=False)[:2000].decode(errors="replace"),
                "oom_killed": state["OOMKilled"], "runtime": container.attrs["HostConfig"]["Runtime"],
                "seconds": round(time.monotonic() - start, 3)}
    finally:
        container.remove(force=True, v=True)
