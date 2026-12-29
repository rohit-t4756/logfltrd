from pydantic import BaseModel

from backend.schemas.anomaly_schema import Anomaly

class AnomalyBatch(BaseModel):
    anomalies: list[Anomaly]
