# Smart Bus Collection & Analytics with Spark and Kafka

(Cloud Computing course assignment)

This project replays real bus GPS data as a live stream. Apache Kafka collects the messages, and Apache Spark Structured Streaming cleans them and computes statistics per bus corridor in 5-minute windows. A small web dashboard shows the results live. The original local setup uses Docker Compose; cloud-ready entry points target Google Cloud.

## Architecture

```
CSV dataset
   |
   v
producer.py  ------------->  Kafka topic "bus-gps"
(dedupe, sort by time,              |
 replay at chosen speed)            v
                        Spark Structured Streaming (bus_analytics.py)
                                    |
              +---------------------+------------------------+
              v                     v                        v
   output/corridor_stats.csv   output/data_quality.csv   Kafka topic "bus-gps-invalid"
   (per corridor, 5-min windows)  (data-gap check)       (rejected readings + reason)
              |                     |
              +----------+----------+
                         v
              Streamlit dashboard (http://localhost:8501)
```

What each part does:

- **producer.py**: reads the CSV, drops exact duplicate rows, sorts by timestamp, and sends each row to Kafka as JSON (message key = bus code). The replay speed is adjustable. It logs what was sent and what Kafka confirmed.
- **Kafka** (single broker, KRaft mode): stores the messages in the topic `bus-gps` (3 partitions).
- **Spark** (local mode, one container): reads the topic, parses the JSON, flags invalid readings, and aggregates per corridor in 5-minute event-time windows.
- **Data-quality check**: compares the total readings of each finished window with the median of the previous 6 windows, and logs a warning when a window is below 70% of it.
- **Dead-letter topic** `bus-gps-invalid`: invalid readings (and messages that cannot be parsed) are sent here as JSON with a `reason`, so they can be inspected instead of silently dropped.
- **make_charts.py**: draws charts from the results CSV.
- **Dashboard** (`dashboard/`): a Streamlit web page in its own container. It reads `output/corridor_stats.csv` and `output/data_quality.csv` every few seconds and shows the results live. It does not talk to Kafka or Spark directly.

## Google Cloud implementation

The cloud adapters preserve the local CSV/Compose workflow while supporting the planned GCP demo:

- **Managed Kafka** stays at three brokers. Capacity may be increased from 3 to 6 vCPUs (with 4 GiB per vCPU); the controller never changes broker count or scales down.
- **Spark Structured Streaming on GKE** can use dynamic executor allocation, with GKE node-pool autoscaling supplying nodes. The Spark image includes the GCS connector and BigQuery client.
- **GCS** holds the input dataset, both Spark checkpoints, and the autoscaler state. **BigQuery** stores run-scoped analytics; the dashboard can read the latest run directly.
- **Cloud Run** can host the dashboard and the IAM-protected Kafka capacity controller. The producer image is intended for a Cloud Run Job.
- Managed Kafka uses OAuth tokens from Application Default Credentials / Workload Identity Federation; do not put service-account keys in images or environment variables.

No GCP resources are created by these files. The controller defaults to dry-run and disabled mode (`AUTOSCALER_DRY_RUN=true`, `AUTOSCALER_ENABLED=false`). Keep these defaults until the Monitoring alert, Pub/Sub push identity, state bucket, capacity limits, and IAM permissions have been verified.

### Cloud runtime configuration

| Component | Required settings |
|---|---|
| Producer Job | `KAFKA_BOOTSTRAP`, `KAFKA_AUTH=oauth`, `DATASET_PATH=gs://BUCKET/OBJECT`; may also set `--speedup` and `--limit` |
| Spark job | `KAFKA_BOOTSTRAP`, `KAFKA_AUTH=oauth`, `OUTPUT_BACKEND=bigquery`, `BQ_PROJECT`, `BQ_DATASET`, unique `RUN_ID`, `CHECKPOINT_PATH=gs://...`, `DL_CHECKPOINT_PATH=gs://...` |
| Dashboard | `BQ_PROJECT`, `BQ_DATASET`, and Cloud Run's `PORT` (defaults to 8080 in the image) |
| Capacity controller | `PROJECT_ID`, `KAFKA_LOCATION`, `KAFKA_CLUSTER`, exact `KAFKA_SCALE_UP_POLICY`, `AUTOSCALER_STATE_BUCKET`; capacity defaults to 3–6 vCPUs and a 15-minute cooldown |

Create the BigQuery dataset and GCS buckets before starting the jobs. Grant the runtime identities only the required bucket, BigQuery, GKE, and Managed Kafka permissions. The GKE Spark driver and executors need Workload Identity Federation; Spark's driver also needs the Kubernetes permissions to create and monitor executor pods. Configure the node pool's autoscaling bounds separately from Spark's executor bounds.

For Spark, use the matching Spark 4.1.1 Kafka connector (`org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1`) and Managed Kafka OAuth handler (`com.google.cloud.hosted.kafka:managed-kafka-auth-login-handler:1.0.7`) when submitting the job. Enable Spark dynamic allocation with shuffle tracking and set explicit minimum/maximum executor counts. A typical run uses the image built from `spark/Dockerfile`; a separate Spark submit command must supply the GKE master, image, Kubernetes service account, Kafka broker endpoint, BigQuery settings, and GCS checkpoint URIs.

The capacity controller accepts only open incidents from the configured Monitoring policy. Route Monitoring notifications through Pub/Sub to the Cloud Run `/scale` endpoint, with Cloud Run IAM restricting invocation to the Pub/Sub push identity. Start in dry-run and check its logged target before enabling updates. It requests a bounded 3-to-6-vCPU capacity change; it is not broker-count autoscaling, and it does not automatically scale down.

### Cloud images

- `producer.Dockerfile`: producer image for a Cloud Run Job.
- `spark/Dockerfile`: Spark 4.1.1 job image with the GCS connector; Kafka and OAuth Java packages are supplied at submission.
- `dashboard/Dockerfile`: Cloud Run-compatible Streamlit image, while Compose retains local port 8501.
- `cloud/Dockerfile.autoscaler`: Flask webhook image for the Cloud Run capacity controller.

The Spark aggregation currently collects each micro-batch's grouped output on the driver and keeps window state in driver memory (with BigQuery restart recovery). This is suitable for the included dataset/demo, but is a driver-side throughput/state limit and should be removed before claiming unbounded horizontal scaling.

### Tests

Run the cloud-adapter unit tests without creating GCP resources:

```bash
python -m unittest discover -s tests -v
```

These tests use fake Google clients and verify OAuth callback behavior, BigQuery row/state handling, dashboard empty-result behavior, GCS input parsing, and autoscaler bounds/dry-run behavior. A live Kafka, Spark-on-GKE, BigQuery, or capacity-update integration test requires the corresponding cloud resources and is not run by this test suite.

## Project structure

```
smartbus/
  docker-compose.yml         Kafka, Spark and dashboard containers
  producer.py               replays the CSV into Kafka
  reset_topic.sh            deletes and recreates the Kafka topics
  make_charts.py            creates charts from output/corridor_stats.csv
  spark/
    stream_to_console.py    simple job: read from Kafka, parse, log what was received
    bus_analytics.py        main job: cleaning, windowed analytics, quality check, dead-letter topic
  cloud/
    kafka_auth.py          Managed Kafka OAuth helpers
    bigquery_sink.py       run-scoped analytics sink and state restoration
    kafka_autoscaler.py    bounded Cloud Run capacity controller
  data/
    bus_gps_dataset.csv     Transjakarta GPS dataset (attribution and license in data/README.md)
  output/                   results and Spark logs
  checkpoints/              Spark streaming checkpoints
  logs/                     producer log
  dashboard/
    app.py                  Streamlit dashboard
    Dockerfile              builds the dashboard image
    requirements.txt        Python packages for the dashboard
```

Files written during a run:

- `output/corridor_stats.csv`: statistics per corridor and 5-minute window
- `output/data_quality.csv`: total readings per window, baseline, ratio, gap flag
- `output/spark_analytics.log`, `output/spark_job.log`: Spark job logs
- `logs/producer.log`: producer log
- `output/charts/`: PNG charts

## Dataset

Bus GPS data from the Transjakarta bus system in Jakarta, Indonesia, downloaded from Kaggle: [[LINK](https://www.kaggle.com/datasets/rasyidstat/transjakarta-bus-gps-data)]. The dataset is included in `data/`; see [data/README.md](data/README.md) for attribution and license terms.

What it contains (as loaded in this project):

- One row = one GPS reading from one bus.
- 775,458 rows, 1,783 distinct buses, 605 distinct trip IDs, 127 distinct corridor values.
- A single day, 2019-11-26, from 14:00:00 to 17:59:59 (about 4 hours, afternoon into evening).
- Readings arrive roughly every 25-35 seconds per bus.

Columns:

| Column | Meaning |
|---|---|
| bus_code | bus identifier (e.g. "DMR 5049") |
| trip_id | trip identifier (e.g. "5.112") |
| gps_datetime | timestamp of the reading |
| location | text field, mostly empty |
| dtd | number between 0 and 1, meaning not documented |
| corridor | corridor identifier, stored as text (e.g. "1", "5H", "10A") |
| longitude, latitude | position in degrees |
| speed | speed, unit not documented (assumed km/h) |
| course | heading in degrees (0-360) |
| color | route color name, partly empty |

Known problems and quirks:

- Only one day and 4 hours of data, so days cannot be compared.
- 48,230 rows (about 6%) are exact duplicates, which are removed, leaving 727,228 rows.
- `location` is empty in about 70% of rows, `color` in about 14%, `trip_id` in 1,667 rows.
- `trip_id` is not unique per bus: on average about 7 different buses share one trip_id.
- Outliers exist (for example a speed of 309, and a longitude of 108.33 while most values are 106.6-106.9).
- Corridor 0 is the most common value (about 14% of rows). Its meaning is not unknown/undocumented. Its rows have much lower speeds and contain all missing trip_ids, so it probably means "no corridor assigned" (idle or not in service). This is an assumption.
- The file is not sorted by time.
- The feed has gaps: total readings per 5-minute window are normally about 15,000-16,500, but dropped sharply around 15:10-15:25 (almost zero at 15:15) and at 17:30. See "Results".

## Requirements

- Windows with WSL2 (Ubuntu). Developed and tested on a laptop with 8 GB RAM, with WSL2 limited to about 5 GB.
- Docker Engine with the Compose plugin, installed inside WSL2 (see Docker's official install guide for Ubuntu).
- Python 3 with `venv`.
- Docker images used: `apache/kafka:3.9.0`, `apache/spark:4.1.1-python3`. 
- Dashboard image: built from `python:3.12-slim`, Streamlit and pandas are installed inside it (versions in `dashboard/requirements.txt`).
- Python packages: see `requirements.txt` and `dashboard/requirements.txt`.

## How to run

Run everything from the project folder inside WSL2.

### 1. Setup (once)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
chmod +x reset_topic.sh
```

Download the dataset from the Kaggle link above and place the CSV in `data/` as `data/bus_gps_dataset.csv`.

### 2. Start the containers

```bash
sudo service docker start      # only needed if Docker is not running yet
docker compose up -d --build dashboard
```

The flag `--build dashboard` is only needed for the very first run. After that, just need to run `docker compose up -d`. If `app.py, requirements.txt or Dockerfile` is modified, run with the flag again.   

This also starts the dashboard container. The first start builds its image, which takes a few minutes.

### 3. Reset the topics and checkpoints

Do this before every run whose numbers you want to compare, because Kafka keeps old messages and Spark remembers how far it has read.

```bash
./reset_topic.sh
rm -rf checkpoints/*
```

### 4. Send the data to Kafka

```bash
python producer.py --file data/bus_gps_dataset.csv
```

Options:

- `--speedup 60` replay speed compared to real time (default 60; `0` = as fast as possible)
- `--limit 1000` send only the first N rows (useful for testing)
- `--topic`, `--bootstrap`, `--log-file`

Quick test: `python producer.py --file data/bus_gps_dataset.csv --limit 1000 --speedup 0`

The last log line should show `sent` equal to `acked` and `failed=0`.

### 5. Run the Spark job

One-shot mode (processes everything currently in the topic, then stops):

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --master "local[2]" \
  --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
  --conf spark.jars.ivy=/tmp/ivy \
  /opt/app/bus_analytics.py --once
```

Live mode: run the same command without `--once` in one terminal, and start the producer in a second terminal (for example `--speedup 600`). Stop Spark with Ctrl+C.

The `4.1.1` in `--packages` must match the Spark version in the image. While a job runs, the Spark UI is available at http://localhost:4040.

Simpler job that only shows what Spark receives from Kafka: replace `bus_analytics.py` with `stream_to_console.py`.

### 6. Check the results

- The Spark `DONE` line. For the full dataset it should show `readings=727228 invalid=133 gap_windows=4`.
- `output/corridor_stats.csv`, `output/data_quality.csv` and the logs in `output/`.
- Rejected readings in Kafka (expect 133 messages):

```bash
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --topic bus-gps-invalid \
  --bootstrap-server localhost:9092

docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic bus-gps-invalid \
  --from-beginning --max-messages 5 --bootstrap-server localhost:9092
```

### 7. Make charts

```bash
python make_charts.py
```

The images are saved to `output/charts/`.

### 8. Stop

```bash
docker compose stop
```

This stops all three containers (Kafka, Spark and the dashboard).

`docker compose down` also removes the containers, and with them the Kafka data.

## Dashboard

A Streamlit page that shows the pipeline results live. Open http://localhost:8501 after `docker compose up -d`. Locally it reads the two CSV files that Spark writes into `output/`; in cloud mode it can read the latest run from BigQuery.

What it shows:

- Headline numbers: readings processed, invalid readings, corridors seen, newest window, data-gap windows
- Average speed per corridor over time, and the 10 slowest corridors in the latest window
- Share of slow readings over time (corridor "0" shown separately)
- Readings per window, with data-gap windows marked in red, and a table of the gap windows
- Sidebar settings: auto-refresh (default every 5 seconds), whether to include the newest window and corridor "0", how many corridors the speed chart shows, extra corridors by name

The newest window is hidden by default because it is still filling up and would look like a sudden drop.

Live demo:

1. `docker compose up -d`
2. Reset everything, including the old results:
   ```bash
   ./reset_topic.sh
   rm -rf checkpoints/*
   rm -f output/corridor_stats.csv output/data_quality.csv
   ```
3. Terminal 1: start the Spark job in live mode (the command from step 5 of "How to run", without `--once`).
4. Terminal 2: `python producer.py --file data/bus_gps_dataset.csv --speedup 60`
5. Watch http://localhost:8501. The whole replay takes about 4 minutes. The data gap around 15:15 shows up as red points on the readings chart.

Notes:

- After editing `dashboard/app.py`, rebuild with `docker compose up -d --build dashboard`. A plain restart keeps the old copy.
- The dashboard container is limited to 512 MB. With Kafka, Spark and the dashboard running, an 8 GB laptop is close to its limit, so close other heavy applications first.
- In live mode, the data-quality check judges a window about 10 minutes of data time after it ends, so gap warnings appear with a delay. The last windows are only judged in `--once` mode.

## Results (full dataset, one run)

- 727,228 readings processed (after removing 48,230 exact duplicates), matching the producer's output exactly.
- 133 readings flagged as invalid (0.02%) and sent to `bus-gps-invalid`.
- 5,449 corridor/window groups (127 corridors, 5-minute windows from 14:00 to 18:00).
- Statistics per group: number of readings, invalid readings, active buses (approximate distinct count), average speed of valid readings, and slow readings.
- 4 windows flagged as data gaps: 15:10 (9,605 readings, 62% of the recent median), 15:15 (55 readings, under 1%), 15:20 (9,819, 65%) and 17:30 (9,952, 61%). The totals still matched end to end, so the gaps are in the source data and not a processing loss. The cause is unknown and averages in those windows are unreliable.

## Assumptions and limitations

- Speed is assumed to be in km/h.
- A reading is treated as invalid if its speed is above 100 or its position is outside a rough bounding box around Jakarta (latitude -6.8 to -5.9, longitude 106.5 to 107.2). These values are constants at the top of `spark/bus_analytics.py`. Some of the flagged readings may be real fast driving.
- "Slow" means speed below 5, which includes parked buses and buses stopped at terminals, so it is not a pure measurement for traffic congestion.
- Corridor 0 is kept as its own group and its meaning is unconfirmed.
- Kafka runs as a single broker and Spark in local mode inside one container, sized for an 8 GB laptop. It does not demonstrate a real multi-node cluster.
- The data covers a single afternoon, so the results describe this sample only.
- Cloud capacity updates are bounded and scale-up only; GKE executor/node autoscaling is configured separately.

## Troubleshooting

- "Cannot connect to the Docker daemon": run `sudo service docker start`.
- Counts in Kafka are higher than expected: old messages are still in the topic. Run `./reset_topic.sh`.
- Spark behaves oddly after a topic reset: clear the old checkpoints with `rm -rf checkpoints/*`.
- Dashboard says "Waiting for Spark results": the Spark job has not written `output/corridor_stats.csv` yet. Start the Spark job and the producer.
- Dashboard shows numbers from an old run: delete `output/corridor_stats.csv` and `output/data_quality.csv` before a new run.
- Edits to `dashboard/app.py` have no effect: rebuild with `docker compose up -d --build dashboard`.
- The laptop freezes: close other applications, or stop the dashboard with `docker compose stop dashboard`.