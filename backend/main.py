import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from backend.utilities.db_persistence import DBPersistence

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

# -------------------------------------------------------------
@backend.get("/")
async def root():
    return {"message" : "Hola Sekai"}


# ------------------------------------------------------------- Anomaly handling


@backend.post("/anomalies")
def persist_and_forward(payload: dict, request: Request):
    '''
    Store in db and send to shipper to forward to a fake log handler service.
    Delegate both to workers using DMQs?
    
    '''
    batch = payload['anomalies']
    request.app.state.db.save_batch(batch)
    return {"saved": len(batch)}



# ------------------------------------------------------------- Health telemetry
@backend.get("/health")
async def health():
    return {"status" : "ok"}