"""OpenAI-compatible mean pooling, multilingual MiniLM (CPU)."""
import numpy as np
import onnxruntime as ort
from fastapi import FastAPI
from pydantic import BaseModel
from tokenizers import Tokenizer

app = FastAPI()
tok = Tokenizer.from_file("/models/tokenizer.json")
tok.enable_truncation(max_length=512)
tok.enable_padding()
cfg = ort.SessionOptions()
cfg.intra_op_num_threads = 2
session = ort.InferenceSession("/models/model.onnx", cfg, providers=["CPUExecutionProvider"])


class Batch(BaseModel):
    input: str | list[str]
    model: str


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/v1/embeddings")
def encode(req: Batch):
    rows = tok.encode_batch([req.input] if isinstance(req.input, str) else req.input)
    mask = np.array([r.attention_mask for r in rows], dtype=np.int64)
    inputs = {"input_ids": np.array([r.ids for r in rows], dtype=np.int64),
              "attention_mask": mask, "token_type_ids": np.zeros_like(mask)}
    vectors = session.run(None, {i.name: inputs[i.name] for i in session.get_inputs()})[0]
    pooled = (vectors * mask[..., None]).sum(axis=1) / mask.sum(axis=1, keepdims=True)
    assert pooled.shape[1] == 384
    return {"model": req.model, "object": "list",
            "data": [{"index": i, "object": "embedding", "embedding": v.tolist()}
                     for i, v in enumerate(pooled)],
            "usage": {"prompt_tokens": int(mask.sum()), "total_tokens": int(mask.sum())}}
