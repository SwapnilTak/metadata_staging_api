from fastapi import FastAPI, HTTPException, Header, Depends
from pydantic import BaseModel
from typing import List, Optional, Any, Dict
from datetime import datetime
import uuid
import os

app = FastAPI(title="Medallion Staging API", version="2.0.0")

# ── Datasets this API accepts ──────────────────────────────────────────────────
DATASETS = ["customers", "products", "orders", "order_items"]

# ── In-memory staging store ───────────────────────────────────────────────────
# One independent store per dataset — separate batch_id space and pulled state.
# Shape: { dataset_name: { batch_id: batch_dict } }
staging_store: Dict[str, Dict[str, dict]] = {ds: {} for ds in DATASETS}

# ── Auth ──────────────────────────────────────────────────────────────────────
API_KEY = os.getenv("API_KEY", "change-me-in-render-env")

def verify_api_key(x_api_key: str = Header(...)):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API Key")
    return x_api_key


def verify_dataset(dataset: str) -> str:
    if dataset not in DATASETS:
        raise HTTPException(status_code=404, detail=f"Unknown dataset '{dataset}'. Valid: {DATASETS}")
    return dataset


# ── Schemas ───────────────────────────────────────────────────────────────────
class Record(BaseModel):
    id: str
    payload: Dict[str, Any]
    generated_at: Optional[str] = None


class BatchPush(BaseModel):
    source: str
    records: List[Record]


class BatchResponse(BaseModel):
    dataset: str
    batch_id: str
    record_count: int
    received_at: str
    status: str


# ── POST /batches/{dataset} — generator pushes data here ──────────────────────
@app.post("/batches/{dataset}", response_model=BatchResponse, dependencies=[Depends(verify_api_key)])
def push_batch(dataset: str, batch: BatchPush):
    dataset = verify_dataset(dataset)
    batch_id = str(uuid.uuid4())
    received_at = datetime.utcnow().isoformat()

    staging_store[dataset][batch_id] = {
        "batch_id": batch_id,
        "dataset": dataset,
        "source": batch.source,
        "records": [r.dict() for r in batch.records],
        "record_count": len(batch.records),
        "received_at": received_at,
        "pulled": False,
    }

    return BatchResponse(
        dataset=dataset,
        batch_id=batch_id,
        record_count=len(batch.records),
        received_at=received_at,
        status="staged",
    )


# ── GET /batches/{dataset} — FDF Web Activity pulls one dataset at a time ─────
@app.get("/batches/{dataset}", dependencies=[Depends(verify_api_key)])
def pull_batches(dataset: str, mark_pulled: bool = True):
    dataset = verify_dataset(dataset)
    store = staging_store[dataset]

    unpulled = {bid: b for bid, b in store.items() if not b["pulled"]}

    if not unpulled:
        return {"dataset": dataset, "batches": [], "total_records": 0, "message": "No new data"}

    total_records = sum(b["record_count"] for b in unpulled.values())

    if mark_pulled:
        for bid in unpulled:
            store[bid]["pulled"] = True

    return {
        "dataset": dataset,
        "batches": list(unpulled.values()),
        "total_records": total_records,
        "pulled_at": datetime.utcnow().isoformat(),
    }


# ── GET /batches/{dataset}/{batch_id} — inspect a specific batch ──────────────
@app.get("/batches/{dataset}/{batch_id}", dependencies=[Depends(verify_api_key)])
def get_batch(dataset: str, batch_id: str):
    dataset = verify_dataset(dataset)
    store = staging_store[dataset]
    if batch_id not in store:
        raise HTTPException(status_code=404, detail="Batch not found")
    return store[batch_id]


# ── GET /health — Render health check + per-dataset visibility ────────────────
@app.get("/health")
def health():
    return {
        "status": "ok",
        "datasets": {
            ds: {
                "staged_batches": len(store),
                "unpulled_batches": sum(1 for b in store.values() if not b["pulled"]),
            }
            for ds, store in staging_store.items()
        },
        "timestamp": datetime.utcnow().isoformat(),
    }


# ── DELETE /batches/{dataset} — cleanup pulled batches for one dataset ────────
@app.delete("/batches/{dataset}", dependencies=[Depends(verify_api_key)])
def clear_pulled_batches(dataset: str):
    dataset = verify_dataset(dataset)
    store = staging_store[dataset]
    pulled_ids = [bid for bid, b in store.items() if b["pulled"]]
    for bid in pulled_ids:
        del store[bid]
    return {"dataset": dataset, "deleted": len(pulled_ids), "remaining": len(store)}