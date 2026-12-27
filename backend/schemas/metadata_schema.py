from pydantic import BaseModel, field_validator

class Metadata(BaseModel):
    ip: str = ""
    retry_count: int = 0

    @field_validator("ip")
    @classmethod
    def strip_nul(cls, value):
        return value.replace("\x00", "")
