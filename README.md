# IoT Lakehouse: Apache Iceberg, Delta Lake and Trino

[![Trino](https://img.shields.io/badge/Trino-Distributed_SQL-4E9BCD?logo=trino&logoColor=white)](https://trino.io/)
[![Apache Iceberg](https://img.shields.io/badge/Apache_Iceberg-Open_Table_Format-1B6DAB)](https://iceberg.apache.org/)
[![Project Nessie](https://img.shields.io/badge/Project_Nessie-Data_Versioning-6C5CE7)](https://projectnessie.org/)
[![Silo](https://img.shields.io/badge/Silo-S3--Compatible_Storage-4B8BBE)](https://github.com/pgsty/silo)
[![Databricks](https://img.shields.io/badge/Databricks-Unity_Catalog-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/product/unity-catalog)
[![PyIceberg](https://img.shields.io/badge/PyIceberg-Python-3776AB?logo=python&logoColor=white)](https://py.iceberg.apache.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-API_Ingestion-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Grafana](https://img.shields.io/badge/Grafana-Analytics-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![AWS](https://img.shields.io/badge/AWS-Cloud_Infrastructure-232F3E?logo=amazonaws&logoColor=white)](https://aws.amazon.com/)
[![Amazon S3](https://img.shields.io/badge/Amazon_S3-Object_Storage-569A31?logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)

**Two table formats. Two catalog systems. Two storage environments. One unified SQL query layer.**

This project explores the architecture of a modern IoT lakehouse, combining open data technologies with managed cloud services to ingest, store, query and visualize simulated sensor data.

It brings together two complementary data paths:

- **Local Apache Iceberg path:** simulated energy readings are written to an
  Iceberg table through Project Nessie and S3-compatible Silo storage.
- **Databricks Delta Lake path:** simulated water readings are sent in batches
  to a FastAPI ingestion gateway. The gateway executes parameterized SQL inserts
  through a Databricks SQL Warehouse, writing the readings to a Delta table on AWS S3.
- **Unified query path:** Trino reads both catalogs and Grafana queries Trino,
  with no Grafana connections to Nessie, Databricks or S3.

The result is one analytical surface for energy and water telemetry:
`local_lake.iot.sensor_readings` for local Iceberg data and
`databricks.iot.sensor_readings` for the Databricks Unity Catalog table.

## Dashboard Preview

<table>
  <tr>
    <td align="center">
      <img src="docs/images/last-day.png" alt="IoT lakehouse dashboard showing the last 24 hours" width="100%">
      <br>
      <strong>Last 24 hours</strong>
    </td>
    <td align="center">
      <img src="docs/images/last-year.png" alt="IoT lakehouse dashboard showing the last year" width="100%">
      <br>
      <strong>Last year</strong>
    </td>
  </tr>
</table>

The dashboard combines the local energy and Databricks water telemetry paths
through Trino. It provides time-series views of power and water measurements,
selected-customer views, and calculated consumption for the chosen time range.

## Architecture

```mermaid
flowchart LR
    subgraph Local["Local Iceberg environment"]
        Energy["simulators/energy_iot_ingestion.py"]
        Nessie["Project Nessie"]
        Silo["Silo S3 storage"]
        Energy -->|"PyIceberg commits"| Nessie
        Energy -->|"Parquet data files"| Silo
        Nessie <-->|"Catalog metadata"| Silo
    end

    subgraph Databricks["Databricks and AWS"]
        Water["simulators/water_iot_ingestion.py"]
        API["FastAPI water_api"]
        Warehouse["Databricks SQL Warehouse"]
        UC["Unity Catalog"]
        S3["AWS S3"]
        Water -->|"HTTP batch POST"| API
        API -->|"Databricks SQL"| Warehouse
        Warehouse -->|"Delta data and<br/>transaction log writes"| S3
        Warehouse -->|"Catalog operations"| UC
        UC -->|"Metadata and credential vending"| S3
    end

    subgraph Analytics["Analytics"]
        Trino["Trino"]
        Grafana["Grafana"]
    end

    Init["sql/initialize.sql"]
    Init -->|"Creates local catalog objects"| Trino
    Trino <-->|"Nessie REST catalog"| Nessie
    Trino <-->|"Direct Iceberg reads"| Silo
    Trino <-->|"Unity Catalog Iceberg REST"| UC
    UC -->|"Temporary S3 credentials"| Trino
    Trino <-->|"Direct Iceberg-compatible<br/>metadata and Parquet reads"| S3
    Grafana -->|"SQL queries"| Trino
```

### Component responsibilities

| Component | Responsibility |
| --- | --- |
| `simulators/energy_iot_ingestion.py` | Generates energy telemetry and appends it to the local Iceberg table |
| `simulators/water_iot_ingestion.py` | Generates water telemetry and sends readings to the FastAPI batch endpoint |
| `water_fastapi/water_api.py` | Validates HTTP requests and executes parameterized inserts in Databricks SQL |
| Project Nessie | Provides the local Iceberg REST catalog |
| Silo | Provides S3-compatible storage for local Nessie and Iceberg data |
| Databricks Unity Catalog | Governs the Delta table and exposes Iceberg-compatible metadata through its REST catalog |
| AWS S3 | Stores the Databricks table data and table metadata |
| Trino | Queries the local and Databricks catalogs through one SQL interface |
| Grafana | Imports its dashboard and visualizes both data paths through Trino |

For the Databricks path, Unity Catalog governs the table and credentials.
Delta UniForm publishes Iceberg-compatible metadata for the table. Trino uses
the Unity Catalog Iceberg REST catalog to obtain table metadata and vended S3
credentials, then reads the underlying data directly from S3.

## Prerequisites

**For the complete local and cloud scenario**

- Docker with the Docker Compose plugin
- Python 3.13
- `uv`
- A Databricks workspace with Unity Catalog
- A running Databricks SQL Warehouse
- AWS credentials and permissions to create/use the S3 location
- A Databricks personal access token for a principal with the required Unity Catalog permissions and SQL Warehouse access.

Install the Python dependencies from the repository root:

```bash
uv sync
```

## 1. Start the local lakehouse

Create the root environment file:

```bash
cp .env.example .env
```

Set at least the Silo, Grafana and Databricks values in `.env`. Never commit
the resulting file or a Databricks token.

Start the containers:

```bash
docker compose up -d
docker compose ps
```

Local service endpoints:

| Service | URL |
| --- | --- |
| Grafana | <http://localhost:3000> |
| Trino | <http://localhost:8080> |
| Silo API | <http://localhost:9000> |
| Silo console | <http://localhost:9001> |
| Project Nessie | <http://localhost:19120> |

Initialize the local customer and Iceberg tables:

```bash
docker compose exec trino trino --file /sql/initialize.sql
```

This creates:

- catalog: `local_lake`
- schema: `local_lake.iot`
- local tables: `local_lake.iot.customers` and
  `local_lake.iot.sensor_readings`
- the corresponding Nessie table: `iot.sensor_readings`

## 2. Configure and prepare Databricks

The Databricks integration stores water telemetry in a Delta Lake table on AWS S3. Unity Catalog exposes Iceberg-compatible metadata and vended credentials, allowing Trino to query the data directly from S3.

### 2.1. Prepare AWS S3 and Unity Catalog

Before creating the table:

1. Create an S3 bucket or select an existing one.
2. Configure an AWS IAM role with access to the table's S3 location.
3. Create a Unity Catalog storage credential using that role.
4. Create an external location covering the table's S3 path.
5. Ensure external data access is enabled in the Unity Catalog metastore.

The identity creating the external table must also have the required Unity Catalog privileges on the storage credential, external location and target schema.

### 2.2. Create the Delta table

The FastAPI gateway writes to `trino_lab.iot.sensor_readings`. In a Databricks SQL Warehouse, execute:

```sql
CREATE CATALOG IF NOT EXISTS trino_lab;
CREATE SCHEMA IF NOT EXISTS trino_lab.iot;

CREATE TABLE trino_lab.iot.sensor_readings (
    device_id STRING,
    event_timestamp TIMESTAMP,
    event_date DATE GENERATED ALWAYS AS (CAST(event_timestamp AS DATE)),
    measurement DOUBLE,
    quality STRING
)
USING DELTA
PARTITIONED BY (event_date)
LOCATION 's3://<S3-BUCKET-NAME>/iot/sensor_readings'
TBLPROPERTIES (
    'delta.enableIcebergCompatV2' = 'true',
    'delta.universalFormat.enabledFormats' = 'iceberg'
);
```

Replace `<S3-BUCKET-NAME>` with your bucket name. The table remains Delta; UniForm generates Iceberg-compatible metadata for external readers. The generated `event_date` column provides daily partitioning.

### 2.3. Grant Unity Catalog permissions

Grant the identity authenticated by Trino permission to discover and read the table and access its external data:

```sql
GRANT USE CATALOG ON CATALOG trino_lab TO `<DATABRICKS-ACCOUNT-NAME>`;

GRANT USE SCHEMA ON SCHEMA trino_lab.iot TO `<DATABRICKS-ACCOUNT-NAME>`;

GRANT SELECT ON TABLE trino_lab.iot.sensor_readings TO `<DATABRICKS-ACCOUNT-NAME>`;

GRANT EXTERNAL USE SCHEMA ON SCHEMA trino_lab.iot TO `<DATABRICKS-ACCOUNT-NAME>`;
```

Use `SELECT user();` to identify the current Databricks SQL session user. Replace the placeholder with the identity used by Trino, which may differ from the FastAPI identity. FastAPI separately needs permission to use the SQL Warehouse and insert into the table.

### 2.4. Configure Trino

Create or update `trino/etc/catalog/databricks.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=<WORKSPACE-URL>/api/2.1/unity-catalog/iceberg-rest
iceberg.rest-catalog.warehouse=trino_lab
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.token=${ENV:DATABRICKS_TOKEN}
iceberg.rest-catalog.vended-credentials-enabled=true
iceberg.security=read_only
fs.s3.enabled=true
s3.region=<AWS-REGION>
```

Set `DATABRICKS_TOKEN` in the root `.env` file and replace the workspace URL and AWS region.

The Trino catalog is named `databricks`, while the Unity Catalog catalog is `trino_lab`. Queries therefore use `databricks.iot.sensor_readings`.

Unity Catalog supplies metadata and temporary S3 credentials; Trino reads the underlying data directly from S3. The catalog is read-only, so ingestion remains the responsibility of Databricks.

Recreate the Trino container to apply the configuration:

```bash
docker compose up -d --force-recreate trino
```

### 2.5. Verify the integration

Check schema discovery:

```bash
docker compose exec trino trino --execute \
  "SHOW SCHEMAS FROM databricks"
```

Then verify table access:

```bash
docker compose exec trino trino --execute \
  "SELECT * FROM databricks.iot.sensor_readings LIMIT 10"
```

Successful execution confirms that Trino can discover and query the Databricks table.

**References:**
- [Databricks: Iceberg reads and external access](https://docs.databricks.com/aws/en/external-access/iceberg)
- [Databricks: Delta UniForm](https://docs.databricks.com/aws/en/delta/uni-form)

## 3. Start the FastAPI ingestion gateway

Create [`water_fastapi/.env`](water_fastapi/.env) from the example:

```bash
cp water_fastapi/.env.example water_fastapi/.env
```

Configure:

```text
DATABRICKS_SERVER_HOSTNAME=<WORKSPACE-HOSTNAME>
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<WAREHOUSE-ID>
DATABRICKS_TOKEN=<PERSONAL-ACCESS-TOKEN>
```

From the repository root, launch the gateway:

```bash
cd water_fastapi
uv run uvicorn water_api:app --host 127.0.0.1 --port 8081 --reload
```

The API exposes:

- `POST /readings` for one reading
- `POST /readings/batch` for a batch of up to 500 readings

For the API to be reachable outside the local machine, launch the same
FastAPI application without loopback-only binding:

```bash
uv run uvicorn water_api:app --reload --host 0.0.0.0 --port 8081
```

Open <http://127.0.0.1:8081/docs> to inspect and test the endpoints.

## 4. Generate telemetry

### Energy simulator

Configure a `.pyiceberg.yaml` file for PyIceberg, using [simulators/.pyiceberg.example.yaml](simulators/.pyiceberg.example.yaml) as a
template. The Nessie producer also accepts `NESSIE_URI`:

```bash
export NESSIE_URI=http://localhost:19120/iceberg/main
cd simulators
uv run python energy_iot_ingestion.py
```

To synthesize readings from January 1 of the current year, replace python execution by:

```bash
uv run python energy_iot_ingestion.py --recover-from-start-of-year
```

### Water meter simulator

With the FastAPI gateway running on port `8081`, start the water meter simulator in another terminal:

```bash
cd simulators
uv run python water_iot_ingestion.py
```

The default endpoint is `http://localhost:8081/readings/batch`. You can override it:

```bash
uv run python water_iot_ingestion.py http://localhost:8081/readings/batch
```

To synthesize water readings from January 1 of the current year, add `--recover-from-start-of-year` parameter to python execution:

```bash
uv run python water_iot_ingestion.py --recover-from-start-of-year
```

The simulator uses ten concurrent producers and batches readings in the API
writer. It flushes when a batch reaches 500 readings or every 90 seconds.

## 5. Configure Grafana

Before importing the dashboard description, configure a Trino data source:

1. Open <http://localhost:3000> and sign in.
2. Open **Connections → Data sources → Add data source**.
3. Choose **Trino**. Docker Compose preinstalls the Trino plugin.
4. Set the server address to `http://trino:8080`. Grafana uses the Docker
   Compose service name, not `localhost`, to reach Trino.
5. Set catalog `local_lake` and schema `iot`.
6. Save and test the data source.

Only after the Trino data source is configured and tested, import
[`grafana/dashboards/CustomersDashboard.json`](grafana/dashboards/CustomersDashboard.json):

1. Open **Dashboards → New → Import**.
2. Upload the JSON file.
3. Map the dashboard's Trino data source to the data source just configured.
4. Open the dashboard and select customer(s).

The dashboard queries:

- local energy readings from `local_lake.iot.sensor_readings`
- local customer/device mappings from `local_lake.iot.customers`
- water readings from `databricks.iot.sensor_readings`

Keep the relevant producers running while viewing live charts.

## Project layout

| Path | Purpose |
| --- | --- |
| `docker-compose.yml` | Grafana, Trino, Nessie and Silo containers |
| `simulators/energy_iot_ingestion.py` | Iceberg energy telemetry simulator |
| `simulators/water_iot_ingestion.py` | FastAPI water telemetry simulator |
| `water_fastapi/water_api.py` | FastAPI gateway into Databricks |
| `trino/etc/catalog/local_lake.properties` | Local Nessie/Iceberg catalog |
| `trino/etc/catalog/databricks.properties` | Unity Catalog Iceberg REST catalog |
| `sql/initialize.sql` | Local customer and sensor table initialization |
| `grafana/dashboards/CustomersDashboard.json` | Grafana energy and water dashboard |
| `nessie/application.properties` | Nessie credentials and storage configuration |
| `pyproject.toml`, `uv.lock` | Python dependencies and locked versions |

## Stop and restart

Stop containers while preserving Silo, Nessie and Grafana volumes:

```bash
docker compose down
```

Restart them:

```bash
docker compose up -d
```

Remove the persisted local service volumes as well:

```bash
docker compose down -v
```

This does not delete the Databricks table or AWS S3 data.

## Troubleshooting

- **Trino cannot resolve the Databricks table:** verify the Unity Catalog
  REST URL, warehouse name, token, catalog/schema names and Delta UniForm metadata.
- **Credential vending fails:** confirm that the Databricks principal and Unity Catalog have access to the external AWS S3 location.
- **FastAPI returns HTTP 500:** inspect the terminal running Uvicorn and verify the workspace hostname, warehouse HTTP path and token in
  `water_fastapi/.env`.
- **The water simulator cannot connect:** confirm that Uvicorn is running on port `8081` and that the API URL is reachable from 
  the simulator environment.
- **Grafana cannot query Trino:** use `http://trino:8080` inside Grafana,
  not `http://localhost:8080`. Confirm that the data source uses `local_lake` and `iot`.
- **The local energy producer cannot find its table:** rerun the initialization command and verify `NESSIE_URI` is reachable from the producer.
- **Ports are already in use:** stop the conflicting process or change the host-side port mapping.
