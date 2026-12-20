from concurrent.futures import ThreadPoolExecutor
import queue
import math
import logging
import os
import random
import threading
import time
from datetime import datetime, timedelta
import argparse

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException

# --------------------------------------------------
# Configuration
# --------------------------------------------------

RECOVERY_TIME = datetime(datetime.now().year, 1, 1, 0, 0, 0)
COMMIT_LOCK = threading.Lock()

NESSIE_URI = os.getenv("NESSIE_URI", "http://localhost:19120/iceberg/main")

TABLE_ID = "iot.sensor_readings"

NUM_THREADS = 10
READING_INTERVAL = 0.01
BATCH_INTERVAL = 90
MAX_BATCH_SIZE = 50000
TIME_JUMPS_IN_SECS = 600

# Arrow schema matching your existing Iceberg table.
ARROW_SCHEMA = pa.schema([
    ("device_id", pa.string()),
    ("event_timestamp", pa.timestamp("us")),
    ("measurement", pa.float64()),
    ("quality", pa.string()),
])

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(threadName)s] %(message)s")


# --------------------------------------------------
# Catalog connection
# --------------------------------------------------

def create_catalog():
    return load_catalog("nessie", type="rest", uri=NESSIE_URI)


# --------------------------------------------------
# Generate one sensor reading
# --------------------------------------------------

def generate_reading(device_id, ts: datetime):
    measurement = round(10 * device_id + random.uniform(-1.5*device_id, 1.5*device_id) + 
                        20 * math.cos(2*math.pi * (ts.timetuple().tm_yday - 1)/ 365.25))
    quality = "BAD" if random.uniform(0, 10) < 3 else "GOOD"
    return {"device_id": f"DEV-{device_id:03d}",
            "event_timestamp": ts,
            "measurement": measurement,
            "quality": quality}


# --------------------------------------------------
# Commit a batch to Iceberg
# --------------------------------------------------

def commit_batch(catalog, rows):

    arrow_table = pa.Table.from_pylist(rows, schema=ARROW_SCHEMA)

    for attempt in range(5):
        try:
            # Reload metadata before every attempt.
            with COMMIT_LOCK:
                table = catalog.load_table(TABLE_ID)
                # Append data and commit the Iceberg snapshot.            
                table.append(arrow_table)
                logging.info("Committed %d readings", len(rows))
                return
        except Exception:
            logging.exception("Commit failed")
            raise


# --------------------------------------------------
# Worker
# --------------------------------------------------


def ingestion_worker(worker_id, stop_event, write_queue, events_recovery):
  logging.info("Worker started")
  if events_recovery:
    start_ts = RECOVERY_TIME
  while not stop_event.is_set():
    if events_recovery and start_ts < datetime.now():
      stop_event.wait(READING_INTERVAL)
      start_ts = start_ts + timedelta(seconds=TIME_JUMPS_IN_SECS + random.uniform(-6, 6))
      write_queue.put(generate_reading(worker_id+1, start_ts))
    else:
      stop_event.wait(TIME_JUMPS_IN_SECS + random.uniform(-6, 6))
      write_queue.put(generate_reading(worker_id+1, datetime.now()))
  logging.info("Worker stopped")


def writer_worker(stop_event, read_queue):
  logging.info("Writer worker started")
  
  catalog = create_catalog()
  batch = []
  last_commit = time.monotonic()

  while not stop_event.is_set() or len(batch) > 0:
    if time.monotonic() - last_commit >= BATCH_INTERVAL or len(batch) >= MAX_BATCH_SIZE:
      commit_batch(catalog, batch)
      logging.info(f"commit_batch called with {len(batch)} records")
      batch = []
      last_commit = time.monotonic()
      continue 
    try:
      reading = read_queue.get(timeout=max(BATCH_INTERVAL - (time.monotonic() - last_commit), 0))
      batch.append(reading)
    except queue.Empty:
          pass

  logging.info("Worker stopped")


# --------------------------------------------------
# Main
# --------------------------------------------------

def parse_args():
  parser = argparse.ArgumentParser()
  parser.add_argument("--recover-from-start-of-year", action="store_true", help="Recover IoT measurements starting from January 1st current year")
  return parser.parse_args()

def main():
  args = parse_args()
  stop_event = threading.Event()
  input_queue = queue.Queue()

  logging.info("Starting %d concurrent IoT producers and 1 lake writer", NUM_THREADS)
  logging.info("IoT measurements will be recovered from start of year" if args.recover_from_start_of_year else
               "No IoT measurements recovery from start of year")
  with ThreadPoolExecutor(max_workers=NUM_THREADS+1, thread_name_prefix="IoT") as executor:
    futures = [executor.submit(ingestion_worker, worker_id, stop_event, input_queue, args.recover_from_start_of_year) 
                               for worker_id in range(NUM_THREADS)]
    futures.append(executor.submit(writer_worker, stop_event, input_queue))
    try:
      while True:
        time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Stopping producers...")
        stop_event.set()
        for future in futures:
          future.result()

    logging.info("All producers and writer stopped")


if __name__ == "__main__":
  main()
