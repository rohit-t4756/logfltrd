from fastapi import FastAPI, Request, Response
from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest, ExportLogsServiceResponse

app = FastAPI()
stats = {"requests": 0, "logs": 0}

@app.post("/v1/logs")
async def ingest(request: Request):
    """
    description: Stand-in for a log service that accepts OpenTelemetry logs (OTLP over HTTP, binary protobuf); Only counts them
    calls: ExportLogsServiceRequest.FromString() - decode the body
    args: request (Request)
    out: Response, an empty ExportLogsServiceResponse; 400 for a body it can't decode
    """
    try:
        body = ExportLogsServiceRequest.FromString(await request.body())
    except DecodeError:
        return Response(status_code=400)
    stats["requests"] += 1
    stats["logs"] += sum(len(scope.log_records) for resource in body.resource_logs for scope in resource.scope_logs)
    return Response(ExportLogsServiceResponse().SerializeToString(), media_type="application/x-protobuf")

@app.get("/stats")
async def get_stats():
    return stats
