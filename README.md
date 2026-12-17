# IoT Lakehouse with Trino and Apache Iceberg

[![Trino](https://img.shields.io/badge/Trino-Distributed_SQL-4E9BCD?logo=trino&logoColor=white)](https://trino.io/)
[![Apache Iceberg](https://img.shields.io/badge/Apache_Iceberg-Open_Table_Format-1B6DAB)](https://iceberg.apache.org/)
[![Project Nessie](https://img.shields.io/badge/Project_Nessie-Data_Versioning-6C5CE7)](https://projectnessie.org/)
[![Silo](https://img.shields.io/badge/Silo-S3--Compatible_Storage-4B8BBE)](https://github.com/pgsty/silo)
[![PyIceberg](https://img.shields.io/badge/PyIceberg-Python-3776AB?logo=python&logoColor=white)](https://py.iceberg.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Grafana](https://img.shields.io/badge/Grafana-Analytics-F46800?logo=grafana&logoColor=white)](https://grafana.com/)

## Overview

A locally runnable IoT analytics stack built with **Apache Iceberg**, **Project Nessie**, **Silo**, **Trino**, and **Grafana**. The Python energy producer creates simulated sensor readings and writes them to the Iceberg table that Grafana queries through Trino.

The project brings together open table formats, a versioned catalog, S3-compatible object storage, distributed SQL, and interactive dashboards. **PyIceberg** provides the producer's programmatic interface to Iceberg; **Trino** provides SQL access for Grafana and initialization.

The focus of the working local path is to demonstrate how independently deployable open technologies can support IoT ingestion, analytical storage, SQL querying, and visualization without depending on a single proprietary data platform.

## Dashboard Preview

<table>
  <tr>
    <td align="center">
      <img src="docs/images/last-day.png" alt="IoT energy dashboard showing the last 24 hours" width="100%">
      <br>
      <strong>Last 24 hours</strong>
    </td>
    <td align="center">
      <img src="docs/images/last-year.png" alt="IoT energy dashboard showing the last year" width="100%">
      <br>
      <strong>Last year</strong>
    </td>
  </tr>
</table>

*Grafana dashboard displaying simulated IoT energy readings queried from Apache Iceberg through Trino.*

The dashboard provides two complementary views:

- **Power measurements over time:** Displays individual customer power measurements alongside an overall average across devices.
- **Energy consumption:** Calculates energy consumed by each selected customer over the chosen time interval, together with the average energy consumption across all devices.

**Equal device weighting:** Overall averages are calculated in two stages. First, readings are averaged per device within each time bucket; then, the resulting device averages are averaged across devices. This ensures that each device contributes equally to the overall average, independently of differences in the number of readings it produces during the selected period.

Calculating energy consumption from fluctuating power measurements requires integration over time. The project uses **numerical integration with the trapezoidal rule** to estimate the area under the power-versus-time curve and calculate energy consumption in kWh. Linear interpolation accounts for readings at the boundaries of the selected analysis period, including partial intervals.

## Databricks Unity Catalog Integration (Exploratory)

The project also documents an exploratory interoperability investigation involving Databricks Unity Catalog and an Iceberg-based lakehouse. This is separate from the local Compose stack described below and is not required to launch it.

The experiment explored Delta Lake UniForm Iceberg compatibility, Unity Catalog's Iceberg REST Catalog endpoint, Trino's REST catalog connector, credential vending, and external S3 storage. The trial workspace's managed table was identified as `TABLE_DB_STORAGE`, a table kind that does not support external access through Unity Catalog's temporary table credentials API. An alternative external-table route could not be validated in the available AWS environment. As a result, this integration remains an incomplete experiment, not a working feature of the local application.

## Architecture

```mermaid
flowchart LR
    Producer["energy_iot_ingestion.py<br/>simulated energy readings"]
    Nessie["Project Nessie<br/>Iceberg catalog"]
    Silo["Silo<br/>S3-compatible storage"]
    Trino["Trino<br/>SQL query engine"]
    Grafana["Grafana<br/>Trino data source + dashboard"]
    Init["sql/initialize.sql<br/>creates schema and tables"]

    Producer -->|"PyIceberg REST commits"| Nessie
    Producer -->|"writes Iceberg data files"| Silo
    Nessie <-->|"catalog and storage references"| Silo
    Init -->|"SQL via Trino"| Trino
    Trino <-->|"resolves Iceberg tables"| Nessie
    Trino <-->|"reads table data"| Silo
    Grafana -->|"SQL queries"| Trino
```

Docker Compose starts Grafana, Trino, Nessie, and Silo. The energy producer is a separate host process: start it after the lakehouse tables have been initialized. The dashboard and SQL setup script are already in the repository.

## Prerequisites

- Docker with the Docker Compose plugin
- Python 3.13
- [uv](https://docs.astral.sh/uv/) for installing and running the Python project

## Launch the application

Run these commands from the repository root.

### 1. Install Python dependencies

```bash
uv sync
```

### 2. Start the lakehouse services

```bash
docker compose up -d
docker compose ps
```

Wait until Trino and Nessie are running before continuing. The local service endpoints are:

| Service | URL |
| --- | --- |
| Grafana | <http://localhost:3000> |
| Trino | <http://localhost:8080> |
| Silo S3 API | <http://localhost:9000> |
| Silo console | <http://localhost:9001> |
| Nessie | <http://localhost:19120> |

### 3. Create the catalog schema and tables

Run the Trino initialization script inside the Trino container:

```bash
docker compose exec trino trino --file /sql/initialize.sql
```

This executes [`sql/initialize.sql`](sql/initialize.sql), which creates the `local_lake.iot` schema, a small `customers` table, and the `sensor_readings` Iceberg table in Silo. The producer accesses the table as `iot.sensor_readings` through Nessie. Trino exposes the same table as `local_lake.iot.sensor_readings` through its `local_lake` catalog.

### 4. Start generating energy readings

#### PyIceberg configuration

Before running the energy producer, create a `.pyiceberg.yaml` file in the project root and configure the Nessie REST catalog connection and Silo S3-compatible storage credentials. See [`.pyiceberg.example.yaml`](.pyiceberg.example.yaml) for the expected configuration structure. Ensure the configured credentials match the Silo credentials defined in your Docker Compose environment.

#### Nessie connection

The producer reads its Nessie REST URL from the `NESSIE_URI` environment variable. It defaults to `http://localhost:19120/iceberg/main`, which works when the producer runs on the host and Docker publishes Nessie on port `19120`. Set the variable before starting the producer if localhost is not reachable from its runtime environment (for example, when running Python inside WSL or another container).

```bash
# Linux/macOS
export NESSIE_URI=http://localhost:19120/iceberg/main
```

```powershell
# Windows PowerShell
$env:NESSIE_URI = "http://localhost:19120/iceberg/main"
```

Replace the example URL with a host address reachable from the environment running Python when needed.

In a second terminal, run:

```bash
uv run python energy_iot_ingestion.py
```

The script starts concurrent simulated producers and batches their readings into Iceberg commits. Leave it running while viewing the dashboard. Stop it with **Ctrl+C**; it will stop the producers and finish its pending write.

To simulate a backfill from January 1 of the current year, run:

```bash
uv run python energy_iot_ingestion.py --recover-from-start-of-year
```

This generates synthetic historical readings rather than restoring real past data. Each device's readings include random variation and yearly seasonality. During the simulated backfill, event timestamps advance by roughly two minutes per reading with randomized 114-126 second steps; once caught up, generation continues in real time at about the same interval.

### 5. Connect Grafana and open the dashboard

1. Open <http://localhost:3000> and sign in with Grafana's initial credentials, `admin` / `admin`; Grafana will prompt you to change the password.
2. Add a **Trino** data source using the Trino plugin installed by Docker Compose (`GF_PLUGINS_PREINSTALL`). Set the server address to `http://trino:8080` (the Compose service name, from Grafana's container), and use catalog `local_lake` and schema `iot`.
3. Use **Dashboards → Import** and select [`grafana/dashboards/CustomersDashboard.json`](grafana/dashboards/CustomersDashboard.json). Choose the Trino data source you just configured if Grafana asks you to map the dashboard's data source.
4. Open the dashboard and select customer(s). Energy panels populate as the producer commits readings.

The generator is not started by Docker Compose; keep its terminal running to continue sending data.

## Project layout

| Path | Purpose |
| --- | --- |
| `docker-compose.yml` | Local service definitions and persistent volumes |
| `energy_iot_ingestion.py` | Simulates energy readings and writes Iceberg batches through Nessie |
| `grafana/dashboards/CustomersDashboard.json` | Grafana energy dashboard |
| `nessie/application.properties` | Nessie configuration for Silo access |
| `sql/initialize.sql` | Creates the Trino schema, sample customers, and sensor table |
| `trino/etc/` | Trino server and Iceberg/Nessie catalog configuration |
| `pyproject.toml`, `uv.lock` | Python project dependencies and locked versions |

## Stop and restart

Stop the containers while preserving their stored data:

```bash
docker compose down
```

Start them again with `docker compose up -d`. To remove the persisted Silo, Nessie, and Grafana data as well, use `docker compose down -v`.

## Troubleshooting

- **The producer cannot connect to Nessie:** Check that Docker is running and port `19120` is published. Confirm that the `NESSIE_URI` environment variable resolves from the environment where Python is running.
- **The generator cannot find its table:** Run `docker compose exec trino trino --file /sql/initialize.sql` after the services are ready, then restart the producer.
- **Grafana cannot query Trino:** From Grafana, use `http://trino:8080`, not `http://localhost:8080`; inside the Grafana container, `localhost` refers to Grafana itself. Confirm that the Trino data source uses the `local_lake` catalog.
- **Ports are already in use:** Stop the conflicting service or change the corresponding host-side port mapping in `docker-compose.yml`.
