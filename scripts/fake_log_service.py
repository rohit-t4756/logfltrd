from fastapi import FastAPI

app = FastAPI()
stats = {"requests": 0, "logs": 0}

@app.post("/ingest")
def ingest(payload: dict):
    stats["requests"] += 1
    stats["logs"] += len(payload["anomalies"])
    return stats