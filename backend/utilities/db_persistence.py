from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from logfltrd.proto_schemas import log_level_pb2

class DBPersistence:
    """
    description: Only place in the backend that holds SQL; Owns one Postgres connection pool, shared by every request
    calls: None
    args: datasourcename - str, Postgres URL, e.g. 'postgresql://user:password@host:port/dbname'
    out: None
    """

    def __init__(self, datasourcename):
        """
        description: Build the pool without connecting; open() does that
        calls: ConnectionPool() - 1 to 5 connections, each checked before it is lent out
        args: datasourcename (str, Postgres URL)
        out: None
        """
        self.pool = ConnectionPool(
            datasourcename, 
            min_size=1, 
            max_size=5,
            open=False,
            check=ConnectionPool.check_connection,
            timeout=3,
            num_workers=4
        )
    
    def open(self):
        """
        description: Open the pool and wait for its first connection; Call once at startup
        calls: ConnectionPool.open() - connect to Postgres
        args: None
        out: None
        raises: psycopg_pool.PoolTimeout if Postgres can't be reached
        """
        self.pool.open(wait=True)
    
    def close(self):
        """
        description: Close the pool and its connections; Call once at shutdown, as a closed pool can't be reopened
        calls: ConnectionPool.close() - close every connection
        args: None
        out: None
        """
        self.pool.close()
    
    def convert_to_record(self, entry):
        """
        description: Turn one anomaly from the shipper's JSON into the values of one table row; Fill in fields the shipper left out; Strip NUL characters, which Postgres text can't hold
        calls:
            LogLevel.Value() - level name to its number
            Jsonb() - wrap the metadata dict for the jsonb column
        args: entry (dict, one item of the shipper's "anomalies" list)
        out: dict, column name to value
        raises: KeyError if timestamp is missing, ValueError if the level name is unknown
        """
        return {
            "timestamp": entry["timestamp"],
            "service": entry.get("service", "").replace("\x00", ""),
            "level": log_level_pb2.LogLevel.Value(entry["level"]) if "level" in entry else 0,
            "trace_id": entry.get("trace_id", "").replace("\x00", ""),
            "original_message": entry.get("original_message", "").replace("\x00", ""),
            "anomaly_score": entry.get("anomaly_score", 0.0),
            "metadata": Jsonb(entry.get("metadata", {})),
        }

    
    def save_batch(self, batch):
        """
        description: Insert a batch of anomalies in one transaction, so all rows are saved or none are; Skip an empty batch
        calls:
            convert_to_record() - build the values of each row
            ConnectionPool.connection() - borrow a connection; commits on success, rolls back on error
            Cursor.executemany() - insert every row
        args: batch (list of dict, the shipper's "anomalies" list)
        out: None
        raises: psycopg.Error if the insert fails, psycopg_pool.PoolTimeout if no connection is free in time
        """
        if not batch:
            return
        
        query = """
            insert into anomalies (timestamp, service, level, trace_id, original_message, anomaly_score, metadata)
            values (%(timestamp)s, %(service)s, %(level)s, %(trace_id)s, %(original_message)s, %(anomaly_score)s, %(metadata)s)
        """

        records = [self.convert_to_record(e) for e in batch]
        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(query, records)
