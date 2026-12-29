from pydantic import BaseModel, AwareDatetime, Field, field_validator

from backend.schemas.metadata_schema import Metadata
from logfltrd.proto_schemas import log_level_pb2

class Anomaly(BaseModel):
    timestamp: AwareDatetime
    service: str = ""
    level: str = "LOG_LEVEL_UNSPECIFIED"
    trace_id: str = ""
    original_message: str = ""
    anomaly_score: float = 0.0
    metadata: Metadata = Field(default_factory=Metadata)

    @field_validator("level")
    @classmethod
    def level_must_be_known(cls, value):
        if value not in log_level_pb2.LogLevel.keys():
            raise ValueError(f"unknown log level {value!r}")
        return value
