import os
from datetime import datetime

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from databricks import sql
import logging

load_dotenv()
logger = logging.getLogger(__name__)

app = FastAPI(title="IoT Databricks Ingestion API")

TABLE_NAME = "trino_lab.iot.sensor_readings"
MAX_BATCH_SIZE = 500


class SensorReading(BaseModel):
  device_id: str
  event_timestamp: datetime
  measurement: float
  quality: str


class ReadingBatch(BaseModel):
  readings: list[SensorReading] = Field(min_length=1, max_length=MAX_BATCH_SIZE)


def get_connection():
  return sql.connect(server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
                     http_path=os.environ["DATABRICKS_HTTP_PATH"],
                     access_token=os.environ["DATABRICKS_TOKEN"])


def reading_parameters(reading: SensorReading):
  return (reading.device_id,
          reading.event_timestamp.isoformat(),
          reading.measurement,
          reading.quality)


@app.post("/readings")
def ingest_reading(reading: SensorReading):
  try:
    with get_connection() as connection:
      with connection.cursor() as cursor:
        cursor.execute(f"""INSERT INTO {TABLE_NAME} (device_id, event_timestamp, measurement, quality) VALUES (?, ?, ?, ?)""",
                       reading_parameters(reading))
    return {"status": "success", "inserted": 1}

  except Exception:
    # Log the exception internally in production.
    logger.exception("Failed to insert sensor reading")
    raise HTTPException(status_code=500, detail="Failed to insert sensor reading")


@app.post("/readings/batch")
def ingest_batch(batch: ReadingBatch):
  try:
    values = ", ".join(["(?, ?, ?, ?)"] * len(batch.readings))
    parameters = [value for reading in batch.readings for value in reading_parameters(reading)]
    query = f"""INSERT INTO {TABLE_NAME} (device_id, event_timestamp, measurement, quality) VALUES {values}"""

    with get_connection() as connection:
      with connection.cursor() as cursor:
        cursor.execute(query, parameters)
    return {"status": "success", "inserted": len(batch.readings)}

  except Exception:
    # Log the exception internally in production.
    logger.exception("Failed to insert a sensor batch reading")
    raise HTTPException(status_code=500, detail="Failed to insert sensor reading batch")
