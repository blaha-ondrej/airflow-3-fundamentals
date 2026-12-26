# 1. Use cases, architecture and the task lifecycle

> Guide topics 1 (use cases) and 2 (concepts). Checked against the Airflow 3.4.1 documentation and a running 3.4.1 container on 26 Dec 2026.
> Related: Dag code in `02-dags-dependencies-operators-sensors.md`, run counting in `03-scheduling-and-dag-runs.md`.

---

## 1. When Airflow is the right tool

Airflow **orchestrates**: it decides what runs, when, in which order, and what happens on failure. The heavy work should happen in the systems it calls.

| Scenario | Airflow? | Why |
|---|---|---|
| Nightly ELT: extract from an API, load to a warehouse, run dbt | Yes | Scheduled, dependent, finite steps with retries |
| Retrain a model every week, publish it only if validation passes | Yes | Dependencies plus branching |
| Run a report as soon as two upstream tables are refreshed | Yes | Asset-aware scheduling |
| Create a cluster, run a job, always delete the cluster | Yes | Setup/teardown, trigger rules |
| Process every click within milliseconds | No | Streaming engine (Flink, Kafka Streams, Spark Streaming). Airflow can start or monitor such a job |
| Transform terabytes inside a Python task on the worker | No | Push the compute to Spark or the warehouse; Airflow triggers it |
| Serve a low-latency web request | No | Task startup takes seconds; use a service |
| Team wants drag-and-drop pipelines without code | Poor fit | Workflows are defined **as code** |

Key words: **batch**, **finite**, **scheduled or event-triggered**, **dependencies**, **code**.

---

## 2. Components

```mermaid
flowchart LR
  subgraph code["Dag bundle (default: dags/ folder)"]
    F["Python Dag files"]
  end
  DP["Dag processor<br/>parses and serializes"]
  DB[("Metadata database")]
  S["Scheduler<br/>creates runs, checks dependencies"]
  E["Executor<br/>runs inside the scheduler"]
  W["Worker<br/>executes the task"]
  A["API server<br/>UI, REST API, Execution API"]
  T["Triggerer<br/>async waiting (optional)"]
  U["You: browser, CLI, REST"]
  F --> DP --> DB
  DB <--> S
  S --- E
  E -->|"queued task"| W
  F -->|"task code"| W
  W -->|"state, XCom, variables"| A
  A <--> DB
  T <--> DB
  U --> A
```

| Component | Does | Does **not** |
|---|---|---|
| **Scheduler** | Creates Dag runs, decides which task instances are ready, hands them to the executor | Run your task code (except that LocalExecutor starts processes there); parse files (Airflow 3) |
| **Executor** | Defines **how and where** tasks run. A configuration property of the scheduler, not a separate process | Decide *when* a task is due |
| **Worker** | Executes the task instance | Talk to the metadata database directly (Airflow 3) |
| **Dag processor** | Parses Dag files and stores serialized Dags | Run tasks. In Airflow 3 it is always its own process |
| **API server** | Serves the UI, the REST API and the Execution API that tasks use. Replaces the Airflow 2 *webserver* | Execute Dag author code |
| **Metadata database** | State of Dags, runs, tasks, variables, connections, XCom. Usually PostgreSQL or MySQL | Store your business data |
| **Triggerer** | Watches deferred tasks in an async loop | Needed at all if nothing is deferred (optional) |
| **Dag bundle** | The source of Dag files: local folder, Git, S3... Default is the `dags` folder | Local bundles do not support versioning |

**Required:** scheduler, Dag processor, API server, metadata database, Dag bundle. **Optional:** separate workers, triggerer, plugins.

### What changed from Airflow 2

| Airflow 2 | Airflow 3 |
|---|---|
| Webserver | API server (`airflow api-server`) |
| Scheduler could parse files itself | Separate Dag processor is mandatory |
| Workers read and wrote the metadata database | Workers use the Task SDK and the **Execution API** |
| `from airflow import DAG`, `airflow.decorators` | `from airflow.sdk import DAG, dag, task` is the public interface (`from airflow import DAG` still works) |

### Executors

| Executor | Runs tasks | Use |
|---|---|---|
| **LocalExecutor** (default) | Processes on the scheduler machine | Development, small single-machine production |
| **CeleryExecutor** | Long-running workers fed by a queue | Many short tasks, low latency |
| **KubernetesExecutor** | One pod per task | Isolation, per-task resources; pod startup adds latency |
| SequentialExecutor | — | **Removed in Airflow 3**; LocalExecutor works with SQLite |

```bash
airflow config get-value core executor     # LocalExecutor
```

---

## 3. From file to finished task

```mermaid
sequenceDiagram
  participant P as Dag processor
  participant D as Metadata DB
  participant S as Scheduler
  participant X as Executor
  participant W as Worker
  participant A as API server
  P->>P: parse the Dag file
  P->>D: store the serialized Dag
  S->>D: read Dags, create a Dag run
  S->>D: dependencies met, task is scheduled
  S->>X: hand over, task is queued
  X->>W: start the task
  W->>A: running
  W->>A: XCom, then success or failed
  A->>D: save the state
```

---

## 4. Task instance states

A **task** is a node in the Dag. A **task instance** is that task in one particular Dag run, and it has a state.

```mermaid
stateDiagram-v2
  [*] --> none
  none --> scheduled: dependencies met
  scheduled --> queued: slot free, sent to executor
  queued --> running: worker starts it
  running --> success
  running --> failed: error, no retries left
  running --> up_for_retry: error, retries left
  up_for_retry --> scheduled: retry_delay passed
  running --> up_for_reschedule: sensor in reschedule mode
  up_for_reschedule --> scheduled: next check
  running --> deferred: waits in the triggerer
  deferred --> scheduled: trigger fired
  none --> upstream_failed: upstream failed
  none --> skipped: branch or trigger rule
```

| State | Meaning | Holds a worker slot? |
|---|---|---|
| `none` | Dependencies not met yet | No |
| `scheduled` | Scheduler decided it should run | No |
| `queued` | Handed to the executor, waiting for a worker | No |
| `running` | Executing | **Yes** |
| `success` / `failed` | Finished; `failed` means no retries left | No |
| `up_for_retry` | Failed, will run again after `retry_delay` (default 5 minutes) | No |
| `up_for_reschedule` | Sensor in `reschedule` mode between checks | No |
| `deferred` | Waiting in the triggerer | No |
| `upstream_failed` | An upstream failed and the trigger rule needed it. The task **never ran** | No |
| `skipped` | Branching, short-circuit, trigger rule | No |
| `restarting`, `removed` | Cleared while running; task disappeared from the Dag | — |
| `awaiting_input` | Human-in-the-loop task waiting for a person (newer 3.x) | No |

Typical happy path: **none → scheduled → queued → running → success**.

**Retries:** `retries=2` means up to **3 attempts**. The default is 0.

---

## 5. Dag run state comes from the leaves

A Dag run is `success` when all **leaf** tasks (tasks with nothing downstream) are `success` or `skipped`. It is `failed` when any leaf is `failed` or `upstream_failed`.

```python
from airflow.sdk import dag, task


@dag(schedule=None)
def leaf_decides():
    @task
    def load():
        raise ValueError("boom")

    @task(trigger_rule="all_done")
    def cleanup():
        print("always runs once load is finished")

    load() >> cleanup()


leaf_decides()
```

`load` fails, `cleanup` succeeds, and the **run is marked success**, because `cleanup` is the only leaf (verified on 3.4.1). To avoid hiding failures, add a leaf that keeps the default rule, or use a teardown task.

---

## 6. Core vocabulary

| Term | One-line answer |
|---|---|
| **Dag** | Directed acyclic graph: tasks plus their dependencies and schedule. Says *how* to run, not what happens inside a task |
| **Dag run** | One execution of a Dag, with a state, `run_id` and logical date |
| **Task / operator** | Operator = template; task = operator used in a Dag |
| **Provider** | Installable package with operators, hooks, sensors and connection types for a system |
| **Hook** | Reusable client for an external system; reads a connection |
| **XCom** | Small message between tasks |
| **Language** | Dags are written in **Python** |
| **Time zone** | Default is **UTC**; stored in UTC internally |

---

## 7. What the exam asks / traps

- [ ] The **executor** decides how and where tasks run; the **worker** runs them; the **scheduler** triggers runs and submits tasks. Learn all three sentences.
- [ ] The executor is part of the scheduler, not a separate service.
- [ ] Airflow 3 wording: *API server*, not webserver. Workers do not access the metadata database directly.
- [ ] The **triggerer** is optional; the Dag processor is not.
- [ ] `queued` = waiting for a worker; `scheduled` = dependencies met. Stuck in `queued` points to worker or slot capacity.
- [ ] `upstream_failed` is not `failed`: the task did not run.
- [ ] A failed task in the middle does not always fail the run; look at the leaves and trigger rules.
- [ ] Airflow is not a streaming or data-processing engine.
- [ ] Default executor: LocalExecutor. An older question may still name SequentialExecutor as the Airflow 2 default.

## Sources
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html
- https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html
- https://airflow.apache.org/docs/apache-airflow/stable/index.html
