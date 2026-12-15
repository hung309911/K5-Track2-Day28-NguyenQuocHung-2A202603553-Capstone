import os
import secrets
import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

env = os.environ.__getitem__
GATEWAY = "http://litellm:4000"


def basic(service, secret=None):
    app = FastAPI(title=service)
    if secret:
        @app.middleware("http")
        async def require(request: Request, call_next):
            if request.url.path not in ("/health", "/metrics") and not secrets.compare_digest(
                    request.headers.get("authorization", ""), "Bearer " + env(secret)):
                return Response(status_code=401)
            return await call_next(request)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
    return app


def embed(texts):
    req = httpx.post(GATEWAY + "/v1/embeddings", headers={"Authorization": "Bearer " + env("MODEL_KEY")},
                     json={"model": "embed", "input": texts}, timeout=90)
    data = req.raise_for_status().json()["data"]
    vectors = [d["embedding"] for d in sorted(data, key=lambda d: d["index"])]
    if len(vectors) != len(texts) or any(len(v) != 384 for v in vectors):
        raise ValueError("Sai số chiều embedding")
    return vectors


def qdrant(method, endpoint="", body=None, missing=False):
    r = httpx.request(method, "http://qdrant:6333/collections/docs" + endpoint,
                      headers={"api-key": env("QDRANT_API_KEY")}, json=body, timeout=30)
    if missing and r.status_code == 404:
        return None
    return r.raise_for_status().json()["result"]
