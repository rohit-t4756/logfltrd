import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from backend.utilities.db_persistence import DBPersistence
from backend.schemas.anomaly_batch_schema import AnomalyBatch

from prometheus_client import Counter, make_asgi_app

# | Config
ROWS_SAVED = Counter("backend_rows_saved_total", "Rows saved to DB by persist_anomalies() on /anomalies")

# This turns the function into something FastAPI can enter and exit that way;
@asynccontextmanager
async def lifespan(app):
    db = DBPersistence(os.environ["DATABASE_URL"])
    db.open()
    app.state.db = db   # app.state is how you store elements that needs to be shared across requests;
    
    try:
        yield           # Everything above it is startup code and everything below is cleanup code;
    finally:
        db.close()

backend = FastAPI(lifespan=lifespan)
backend.mount("/metrics", make_asgi_app())

# -------------------------------------------------------------
@backend.get("/")
async def root():
    return {"message" : "logfltrd backend; see /docs for the API"}


# ------------------------------------------------------------- Anomaly handling


@backend.post("/anomalies")
def persist_anomalies(payload: AnomalyBatch, request: Request):
    """
    description: Save one batch of anomalies; Bad input gets a 422 before this runs
    calls: DBPersistence.save_batch() - insert the batch in one transaction
    args: payload (AnomalyBatch), request (Request, gives access to app.state.db)
    out: dict, number of rows saved
    """
    batch = [anomaly.model_dump() for anomaly in payload.anomalies]
    request.app.state.db.save_batch(batch)
    if batch:
        ROWS_SAVED.inc(len(batch))
    return {"saved": len(batch)}



# ------------------------------------------------------------- Health telemetry
@backend.get("/health")
async def health():
    return {"status" : "ok"}
