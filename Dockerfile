FROM python:3.12-slim-bookworm AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2 TOKIO_WORKER_THREADS=2
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
FROM base AS services
RUN pip install --no-cache-dir langgraph-prebuilt==1.0.8
COPY app/ .
USER 65534
CMD ["sh","-c","exec uvicorn ${MODULE}:app --host 0.0.0.0 --port 8000 --no-access-log"]
FROM base AS lake
COPY requirements-lake.txt .
RUN pip install --no-cache-dir -r requirements-lake.txt
COPY app/ .
USER 65534
CMD ["uvicorn","pipeline:app","--host","0.0.0.0","--port","8000","--no-access-log"]
FROM python:3.12-slim-bookworm AS embedding
WORKDIR /srv
ENV OMP_NUM_THREADS=2 OPENBLAS_NUM_THREADS=1 TOKENIZERS_PARALLELISM=false
RUN pip install --no-cache-dir fastapi==0.121.3 uvicorn==0.38.0 onnxruntime==1.23.2 tokenizers==0.22.1 numpy==2.3.5
COPY app/embedding.py .
USER 65534
CMD ["uvicorn","embedding:app","--host","0.0.0.0","--port","8000","--no-access-log"]
