# 5. XCom, variables, connections, providers and best practices

> Guide topics 9 (XComs), 11 (best practices), 12 (connections), 15 (variables). Behaviour checked on Airflow 3.4.1.

---

## 1. Which one do I need?

| | XCom | Variable | Connection |
|---|---|---|---|
| Holds | Small result of a task | Global setting | Credentials and address of a system |
| Scope | One task instance in one Dag run | Whole environment | Whole environment |
| Identified by | `key` + `task_id` + `dag_id` + run | key | `conn_id` |
| Typical content | File path, row count, id | Environment name, threshold, list of countries | Host, login, password, port |
| Environment variable | — | `AIRFLOW_VAR_<KEY>` | `AIRFLOW_CONN_<CONN_ID>` |

---

## 2. XCom

```python
from airflow.sdk import dag, task


@dag(schedule=None)
def xcom_demo():
    @task
    def extract(ti=None):
        ti.xcom_push(key="row_count", value=42)   # explicit key
        return {"path": "s3://bucket/file.csv"}   # key "return_value"

    @task
    def report(ti=None):
        rows = ti.xcom_pull(task_ids="extract", key="row_count")   # 42
        info = ti.xcom_pull(task_ids="extract")                    # the dict
        nothing = ti.xcom_pull(key="row_count")                    # None in Airflow 3
        print(rows, info, nothing)

    extract() >> report()


xcom_demo()
```

| Fact | Detail |
|---|---|
| `xcom_push(key, value)` | Stores a value |
| `xcom_pull(task_ids, key="return_value")` | Reads it. Default key is `return_value` |
| Implicit push | The return value of a `@task` or operator (`do_xcom_push=True`) |
| ⚠ Airflow 3 change | Without `task_ids` it looks **only at the current task**. Airflow 2 searched all tasks |
| Storage | **Metadata database**, unless a custom XCom backend is configured |
| Size | For small metadata only. The database sets the limit. Astronomer's guide for Airflow 3: PostgreSQL 256 MiB, SQLite 1 GB, MySQL `max_allowed_packet` (64 MiB by default). ⚠ Older material says PostgreSQL 1 GB and MySQL 64 KB |
| Type | Must be serializable. A plain custom object raises `TypeError` |
| Retry | XComs of the task are cleared when it runs again |
| In templates | `{{ ti.xcom_pull(task_ids='extract', key='row_count') }}` |

**Large data:** write it to object storage and pass the **path**, or configure an object storage XCom backend.

---

## 3. Variables

```python
from airflow.sdk import dag, task


@dag(schedule=None)
def variable_demo():
    @task
    def use():
        from airflow.sdk import Variable

        env = Variable.get("environment", default="dev")            # string
        cfg = Variable.get("config", deserialize_json=True, default={})  # dict
        print(env, cfg.get("countries"))

    use()


variable_demo()
```

| Way to create | Example | Visible in the UI? |
|---|---|---|
| UI | Admin → Variables | Yes |
| CLI | `airflow variables set environment prod` | Yes |
| REST API | `POST /api/v2/variables` | Yes |
| Environment variable | `AIRFLOW_VAR_ENVIRONMENT=prod` | **No** |
| Secrets backend | Vault, AWS, GCP, Azure | **No** |

| Fact | Detail |
|---|---|
| Stored as | A string; use `deserialize_json=True` to get a dict or list |
| Missing without default | Raises an error (`VARIABLE_NOT_FOUND`) |
| Argument name | `default=` in `airflow.sdk` (Airflow 2: `default_var=`, now a `TypeError`) |
| In templates | `{{ var.value.environment }}`, `{{ var.json.config.countries }}` |
| **Masking** | The value is hidden (`***`) in the UI and logs when the **name** contains a keyword: `password`, `passwd`, `secret`, `token`, `api_key`, `apikey`, `access_token`, `private_key`, `passphrase`, `authorization`... |

So `slack_token` and `my_api_key` are masked, `db_url` is **not**.

**Avoid `Variable.get()` at the top level of a Dag file.** It is executed at every parse. Use it inside a task or as a template.

---

## 4. Connections

| Way to create | Visible in the UI? |
|---|---|
| UI: Admin → Connections | Yes |
| CLI: `airflow connections add` | Yes |
| REST API | Yes |
| Environment variable or Astro `.env` | **No** |
| Secrets backend | **No** |

### Environment variable

```bash
# URI format
AIRFLOW_CONN_MY_POSTGRES='postgres://user:p%40ss@db.example.com:5432/sales?sslmode=require'

# JSON format
AIRFLOW_CONN_MY_API='{"conn_type": "http", "host": "https://api.example.com", "password": "secret"}'
```

```text
AIRFLOW_CONN_MY_POSTGRES = postgres :// user : p%40ss @ db.example.com : 5432 / sales ? sslmode=require
             └ conn_id     └ type      └ login └ password └ host           └ port └ schema └ extra
```

- **conn_id** is the part after `AIRFLOW_CONN_`, in lower case: `my_postgres`.
- Single underscores around `CONN` and `VAR`. Configuration options use double: `AIRFLOW__CORE__PARALLELISM`.
- Special characters must be URL-encoded: `@` → `%40`, `/` → `%2F`. JSON avoids that.

### Lookup order

```mermaid
flowchart LR
  T["Task asks for my_db"] --> S["1. Secrets backend"]
  S -->|"not found"| E["2. Environment variable"]
  E -->|"not found"| D["3. Metadata database"]
  D -->|"not found"| X["Error"]
```

The first hit wins, so an environment variable **overrides** the entry in the UI.

### Security

- Passwords and extras in the database are encrypted with **Fernet**.
- The **Test connection** button is disabled by default (`[core] test_connection = Disabled`).
- Never hard-code credentials in a Dag; refer to a `conn_id`.

---

## 5. Providers and hooks

```mermaid
flowchart LR
  P["Provider package<br/>apache-airflow-providers-postgres"] --> H["Hooks"]
  P --> O["Operators"]
  P --> S["Sensors"]
  P --> C["Connection types"]
  O -->|"uses"| H
  S -->|"uses"| H
  H -->|"reads"| CN["Connection"]
```

- Installed separately from the core and versioned separately: `pip install apache-airflow-providers-postgres`, in Astro a line in `requirements.txt`.
- `PythonOperator` and `BashOperator` live in the **standard** provider since Airflow 3.
- Find them in the Astronomer Registry; list the installed ones with `airflow providers list` or `airflow info`.

---

## 6. Best practices

| Rule | Bad | Good |
|---|---|---|
| **No heavy top-level code** | API call or query outside a task runs at **every parse** | Put it in a task |
| **Idempotent tasks** | `INSERT` on every run | Upsert, or delete and insert one partition |
| **Do not use now()** | `datetime.now()` for selecting data | `{{ ds }}`, `logical_date` |
| **Atomic tasks** | Extract + transform + load in one task | One step per task, so a retry repeats only what failed |
| **Static `start_date`** | `start_date=datetime.now()` | A fixed date |
| **No local files between tasks** | Write `/tmp/x`, read it in the next task | Object storage; tasks may run on different machines |
| **Retries** | Default 0 | `default_args={"retries": 2}` |
| **Secrets** | Password in code | Connection |
| **Heavy imports** | `import pandas` at the top | Import inside the task |
| **Unique ids** | Two Dags with the same `dag_id` | One id per Dag |

Before:

```python
# broken: runs an API call on every parse and is not idempotent
import requests
from airflow.sdk import dag, task

DATA = requests.get("https://api.example.com/orders").json()


@dag(schedule="@daily")
def orders():
    @task
    def load():
        for row in DATA:
            print(f"INSERT INTO orders VALUES ({row})")

    load()


orders()
```

After:

```python
from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule="@daily", start_date=datetime(2026, 1, 1), default_args={"retries": 2})
def orders_fixed():
    @task
    def extract(ds=None) -> str:
        import requests

        response = requests.get("https://api.example.com/orders", params={"day": ds}, timeout=30)
        response.raise_for_status()
        return f"s3://raw/orders/{ds}.json"      # store the data there, pass the path

    @task
    def load(path: str, ds=None):
        print(f"DELETE FROM orders WHERE day = '{ds}'; COPY orders FROM '{path}'")

    load(extract())


orders_fixed()
```

---

## 7. What the exam asks / traps

- [ ] XCom = small data; it is stored in the metadata database.
- [ ] `xcom_pull(key="x")` without `task_ids` returns `None` for another task's value in Airflow 3.
- [ ] Environment variables and secrets backends are **not** visible in the UI but work in tasks.
- [ ] Read the `conn_id` from the variable name, not from the URI: `AIRFLOW_CONN_SALES_DB=postgres://...` → `sales_db`.
- [ ] `AIRFLOW_CONN_X` (single underscores) versus `AIRFLOW__SECTION__KEY` (double).
- [ ] JSON variable → `deserialize_json=True`; without it you get a string.
- [ ] Masking depends on the variable **name**.
- [ ] Code outside tasks runs at every parse.
- [ ] Hook = talks to the system; operator = task built on the hook; provider = the package.

## Sources
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/variables.html
- https://airflow.apache.org/docs/apache-airflow/stable/howto/variable.html
- https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html
- https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/mask-sensitive-values.html
- https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/secrets-backend/index.html
- https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html
- https://airflow.apache.org/docs/apache-airflow-providers/index.html
- https://www.astronomer.io/docs/learn/airflow-passing-data-between-tasks
