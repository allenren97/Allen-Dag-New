# Allen Dag — YAML-driven Airflow ETL

Airflow DAGs that pull tables from source databases, optionally transform
them, and upload Parquet to a cloud blob store. Each table is one **TaskGroup**
inside a DAG folder (`sda_daily`, `sda_monthly`, `rrap_weekly`, …).

Configuration is **YAML menus** you can author by hand. `common_lib` reads
those recipes, dispatches to connector and transform handlers, and builds the
TaskGroup. `dag.py` discovers tables from `config/extract/` and attaches groups.

---

## Table of contents

1. [Repository layout](#repository-layout)
2. [End-to-end flow](#end-to-end-flow)
3. [Setup](#setup)
4. [Running the DAGs in Airflow](#running-the-dags-in-airflow)
5. [YAML layout (stage configs)](#yaml-layout-stage-configs)
6. [Adding a new import connector](#adding-a-new-import-connector)
7. [Adding a new export connector](#adding-a-new-export-connector)
8. [Adding a new transform handler](#adding-a-new-transform-handler)
9. [Configuration & environment variables](#configuration--environment-variables)
10. [Troubleshooting](#troubleshooting)

---

## Repository layout

```text
.
├── requirements.txt
├── README.md
├── common_lib/
│   ├── connector_class/          # IMPORT_CONNECTORS / EXPORT_CONNECTORS
│   ├── config/                   # discover tables and load stage YAML
│   ├── transforms/               # TRANSFORM_HANDLERS (helloworld1, helloworld2, …)
│   └── tasks/
│       ├── stage_tasks.py        # run_extract, run_transform, run_upload
│       └── build_table_taskgroup.py
└── sda_daily/                    # one folder per DAG (same shape for other cadences)
    ├── dag.py                    # one TaskGroup per config/extract/*.yaml stem
    └── config/
        ├── extract/              # per-table extract recipe (+ include_transform switch)
        ├── upload/               # per-table upload recipe
        └── transform/            # per-table transform recipe when enabled
```

`sda_monthly/` and `rrap_weekly/` follow the same shape.

---

## End-to-end flow

```text
config/extract/<table>.yaml   (discovered → table name = file stem)
        │
        ▼
build_table_taskgroup(dag_dir, table_name)     ← common_lib.tasks
        │
        ├── config/extract/<table>.yaml  → IMPORT_CONNECTORS[engine]
        ├── config/transform/<table>.yaml → TRANSFORM_HANDLERS[handler]  (optional)
        └── config/upload/<table>.yaml   → EXPORT_CONNECTORS[…]

Wiring (``include_transform`` on the extract YAML, default false):
  • false  →  extract >> upload
  • true   →  extract >> transform >> upload  (requires config/transform/<table>.yaml)
```

`dag.py`:

```python
from common_lib.config.table_config import discover_table_names
from common_lib.tasks.build_table_taskgroup import build_table_taskgroup

with DAG(dag_id=HERE.name, schedule="@daily", ...):
    for table_name in discover_table_names(HERE):
        build_table_taskgroup(HERE, table_name)
```

---

## Setup

```bash
cd "<path to this repo>"

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Pinned dependencies (see `requirements.txt`):

- `apache-airflow==2.10.5`
- `apache-airflow-providers-microsoft-mssql==3.9.2`
- `apache-airflow-providers-microsoft-azure==10.5.1`
- `pandas==2.2.3`
- `pyarrow==17.0.0`
- `PyYAML==6.0.2`

---

## Running the DAGs in Airflow

```bash
export AIRFLOW_HOME="$(pwd)/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export PYTHONPATH="$(pwd)"

airflow db migrate
airflow users create \
  --username admin --password admin \
  --firstname a --lastname a --role Admin --email a@a.com

airflow standalone
```

Then open the URL Airflow prints (typically `http://localhost:8080`) and:

1. **Admin → Connections** — add the connection ids your YAMLs reference.
2. Unpause `sda_daily` / `sda_monthly` / `rrap_weekly` and trigger a run.

```bash
airflow dags trigger sda_daily
```

---

## YAML layout (stage configs)

Paths are **by convention** — same `<table>` stem in each folder:

| Path | Required |
| --- | --- |
| `config/extract/<table>.yaml` | yes (defines which tables exist in the DAG) |
| `config/upload/<table>.yaml` | yes |
| `config/transform/<table>.yaml` | when `include_transform: true` on extract YAML |

### Extract — `config/extract/<table>.yaml`

```yaml
include_transform: false
engine: mssql
connection_id_import: sda_sql
database: TLCDW
schema: dbo
table: FileInfo
predicate: null
```

| Field | Required | Meaning |
| --- | --- | --- |
| `include_transform` | no (default `false`) | When `true`, wires transform and requires `config/transform/<table>.yaml` |
| `engine` | yes | Must match a key in `IMPORT_CONNECTORS` |
| `connection_id_import`, `database`, `schema`, `table` | yes | Passed to the import connector |
| `predicate` | no | SQL fragment after `WHERE` |

With transform, set `include_transform: true` on the extract YAML and add
`config/transform/<table>.yaml`.

### Upload — `config/upload/<table>.yaml`

```yaml
connection_id_export: azure-sas
database: TLCDW
schema: dbo
table: FileInfo
# export_engine: azure_blob   # optional when multiple exporters exist
```

### Transform — `config/transform/<table>.yaml`

```yaml
handler: helloworld1
message: optional note for the placeholder
```

`handler` must match a key in `TRANSFORM_HANDLERS`
(`helloworld1`, `helloworld2` are pass-through placeholders today).

### Adding a new table to a DAG

1. Add `config/extract/<Table>.yaml` and `config/upload/<Table>.yaml` (same stem).
2. Optionally set `include_transform: true` on extract and add `config/transform/<Table>.yaml`.

No code changes in `dag.py` are required — discovery picks up new extract configs.

---

## Adding a new import connector

Drop `common_lib/connector_class/<engine>.py` with a `BaseImportConnector`
subclass setting `ENGINE = "<engine>"`. The registry picks it up automatically.
Reference `engine: <engine>` in the extract YAML.

See existing `mssql.py` and `db2.py` for examples.

---

## Adding a new export connector

Drop `common_lib/connector_class/<target>.py` with a `BaseExportConnector`
subclass setting `EXPORT = "<name>"`. Reference `export_engine: <name>` in
upload YAML when more than one exporter is registered.

---

## Adding a new transform handler

1. Add `common_lib/transforms/<handler>.py` with a `run(cfg, yaml_path, upstream_task_ids) -> str`
   function that returns the parquet path for the next stage (usually pass-through
   or a new path after processing).
2. Register it in `common_lib/transforms/__init__.py`:

   ```python
   TRANSFORM_HANDLERS = {
       "helloworld1": helloworld1.run,
       "my_transform": my_transform.run,
   }
   ```

3. Point a transform YAML at `handler: my_transform`.

The builder and `dag.py` stay unchanged.

---

## Configuration & environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `AIRFLOW_LANDING_DIR` | `/tmp/airflow_landing` | Root directory for local Parquet files |

Import connectors write under
`<AIRFLOW_LANDING_DIR>/<dag_id>/<run_date>/<database>_<schema>/<table>_<ts>.parquet`.

---

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `Unsupported engine` in extract | `engine` in extract YAML does not match `IMPORT_CONNECTORS` |
| `Unknown transform handler` | `handler` in transform YAML not registered in `TRANSFORM_HANDLERS` |
| `include_transform is true but missing config/transform/...` | Switch on in extract YAML without matching transform file |
| `extract YAML requires 'schema'` | Add `schema:` to extract (and upload) YAML |
| `No parquet path returned by …` | Upstream task failed or did not return a path string |
| `BaseConnector is missing required argument(s): schema` | Empty or missing `schema` in stage YAML |
