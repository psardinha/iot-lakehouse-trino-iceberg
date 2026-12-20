from concurrent.futures import ThreadPoolExecutor
import argparse
import json
import logging
import math
import queue
import random
import threading
import time
from datetime import datetime, timedelta
from urllib.request import Request, urlopen

# --------------------------------------------------
# Configuration
# --------------------------------------------------

API_URL = "http://127.0.0.1:8081/readings/batch"

NUM_THREADS = 10
READING_INTERVAL = 0.01
BATCH_INTERVAL = 90
MAX_BATCH_SIZE = 500
TIME_JUMPS_IN_SECS = 900

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(threadName)s] %(message)s")


# --------------------------------------------------
# Send a batch to the FastAPI ingestion service
# --------------------------------------------------

def send_batch(rows, url):
  if not rows:
    return

  payload = {"readings": [{**reading, "event_timestamp": reading["event_timestamp"].isoformat()}
             for reading in rows]}

  request = Request(url, data=json.dumps(payload).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST")

  with urlopen(request, timeout=30) as response:
    result = json.loads(response.read().decode("utf-8"))

  logging.info("API response: %s; sent %d readings", result, len(rows))


# --------------------------------------------------
# Generate one sensor reading
# --------------------------------------------------

def generate_reading(device_id, ts: datetime):
  measurement = round((20*device_id + random.uniform(-2 * device_id, 2 * device_id) +
                7 * math.cos(math.pi + 2 * math.pi * (ts.timetuple().tm_yday - 1) / 365.25))/1000.0,3)

  quality = "BAD" if random.uniform(0, 10) < 3 else "GOOD"
  return {"device_id": f"DEV-{device_id:03d}",
          "event_timestamp": ts,
          "measurement": measurement,
          "quality": quality}


# --------------------------------------------------
# Producer worker
# --------------------------------------------------

def ingestion_worker(worker_id, stop_event, write_queue, events_recovery):
  logging.info("Producer started")
  if events_recovery:
    start_ts = datetime(datetime.now().year, 1, 1, 0, 0, 0)
  while not stop_event.is_set():
    if events_recovery and start_ts < datetime.now():
      if stop_event.wait(READING_INTERVAL):
        break
      start_ts += timedelta(seconds=TIME_JUMPS_IN_SECS + random.uniform(-15, 15))
      reading = generate_reading(worker_id + 1, start_ts)
    else:
      if stop_event.wait(TIME_JUMPS_IN_SECS + random.uniform(-15, 15)):
        break
      reading = generate_reading(worker_id + 1, datetime.now())
    write_queue.put(reading)

  logging.info("Producer stopped")


# --------------------------------------------------
# Writer worker
# --------------------------------------------------

def writer_worker(read_queue, url):
  logging.info("API writer started")

  batch = []
  last_commit = time.monotonic()
  while True:
    # If there are readings waiting, flush when the interval expires.
    # If the batch is empty, wait for the next reading.
    if batch:
      timeout = max(BATCH_INTERVAL - (time.monotonic() - last_commit), 0)
    else:
      timeout = BATCH_INTERVAL

    try:
      reading = read_queue.get(timeout=timeout)

      # None signals that all producers have stopped.
      if reading is None:
        break

      batch.append(reading)

    except queue.Empty:
      pass

    should_commit = batch and (len(batch) >= MAX_BATCH_SIZE or time.monotonic() - last_commit >= BATCH_INTERVAL)
    if should_commit:
      send_batch(batch, url)
      logging.info("Sent batch containing %d readings", len(batch))
      batch = []
      last_commit = time.monotonic()

  # Flush the final, possibly smaller batch.
  if batch:
    send_batch(batch, url)
    logging.info("Sent final batch containing %d readings", len(batch))
  logging.info("API writer stopped")


# --------------------------------------------------
# Main
# --------------------------------------------------

def parse_args():
  parser = argparse.ArgumentParser()
  parser.add_argument("url", nargs="?", default="http://localhost:8081/readings/batch", 
                      help="Mandatory batch API URL, e.g. http://localhost:8081/readings/batch")
  parser.add_argument("--recover-from-start-of-year", action="store_true", help="Recover IoT measurements starting from January 1st current year")
  return parser.parse_args()


def main():
  args = parse_args()

  stop_event = threading.Event()
  input_queue = queue.Queue()

  logging.info("Starting %d concurrent IoT producers and 1 API writer", NUM_THREADS)
  logging.info("IoT measurements will be recovered from start of year"
               if args.recover_from_start_of_year else "No IoT measurements recovery from start of year")

  with ThreadPoolExecutor(max_workers=NUM_THREADS + 1, thread_name_prefix="IoT") as executor:
    producers = [executor.submit(ingestion_worker, worker_id, stop_event, input_queue, args.recover_from_start_of_year)
                 for worker_id in range(NUM_THREADS)]
    writer = executor.submit(writer_worker, input_queue, args.url)
    try:
      while True:
        time.sleep(3)
    except KeyboardInterrupt:
      logging.info("Stopping producers...")
      stop_event.set()

      # Wait until every producer has finished.
      for future in producers:
        future.result()

      # Tell the writer that no more readings will arrive.
      input_queue.put(None)
      # Wait for the writer to send its remaining batch.
      writer.result()

  logging.info("All producers and API writer stopped")


if __name__ == "__main__":
  main()
