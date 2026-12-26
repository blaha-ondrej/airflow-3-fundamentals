# 2. Dags, dependencies, operators and sensors

> Guide topics 2 (defining Dags), 3 (dependencies), 10 (operators), 13 (tasks), 14 (sensors). Every Dag below was loaded by Airflow 3.4.1.

---

## 1. Three ways to define a Dag

**Context manager**

```python
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(dag_id="with_style", schedule="@daily", tags=["demo"]):
    BashOperator(task_id="hello", bash_command="echo hello")
```

**Constructor**, passing `dag=` to each operator

```python
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

my_dag = DAG(dag_id="constructor_style", schedule="@daily")
BashOperator(task_id="hello", bash_command="echo hello", dag=my_dag)
```

**Decorator (TaskFlow)**

```python
from airflow.sdk import dag, task


@dag(schedule="@daily", tags=["demo"])
def decorator_style():
    @task
    def hello():
        return "hello"

    hello()


decorator_style()   # without this call there is no Dag
```

| Mistake | Result |
|---|---|
| `@dag` function never called | No Dag and **no import error** |
| `@task` function never called | The task is not in the Dag |
| Operator outside any Dag context | Task belongs to no Dag and never runs |
| Dag created inside a normal function and not returned to the top level | Not discovered; only objects in `globals()` are loaded |
| Same `task_id` twice in one Dag | `DuplicateTaskIdFound` import error |
| `a >> b >> a` | `AirflowDagCycleException` |
| Space in `dag_id` | `ValueError`: only letters, digits, dashes, dots, underscores |

### Parameters

`dag_id` is the **only required** one (with `@dag` it defaults to the function name).

| Parameter | Default in Airflow 3 | Meaning |
|---|---|---|
| `schedule` | `None` | When to run. Replaces `schedule_interval` |
| `start_date` | `None` | Earliest date for scheduled runs. Required if `catchup=True` |
| `end_date` | `None` | Last date for scheduled runs |
| `catchup` | `False` | Create runs for missed dates |
| `default_args` | `{}` | Default **task** arguments |
| `max_active_runs` | 16 | Concurrent runs of this Dag |
| `max_active_tasks` | 16 | Concurrent tasks (3.4 docs: per Dag run) |
| `tags`, `description`, `doc_md` | — | Organisation and documentation |

### `default_args`

```python
from datetime import timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="defaults_demo",
    schedule=None,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
):
    a = BashOperator(task_id="a", bash_command="echo a")              # retries = 2
    b = BashOperator(task_id="b", bash_command="echo b", retries=0)   # retries = 0
    a >> b
```

Arguments set on the task **win** over `default_args`. `schedule` or `catchup` inside `default_args` do nothing for the Dag: they are Dag parameters, not task parameters.

---

## 2. Dependencies

They are set in the **Dag file**, not in the UI. They define **order**, not data transfer.

| Code | Meaning |
|---|---|
| `a >> b` | b runs after a |
| `b << a` | the same |
| `a.set_downstream(b)` / `b.set_upstream(a)` | the same |
| `a >> [b, c] >> d` | fan-out, then fan-in |
| `chain(a, [b, c], [d, e], f)` | pairwise: b→d, c→e. Lists must have equal length |
| `cross_downstream([a, b], [c, d])` | every task on the left → every task on the right |
| `[a, b] >> [c, d]` | **TypeError**: Python lists do not support `>>` |

```mermaid
flowchart LR
  subgraph one["a >> [b, c] >> d"]
    a1[a] --> b1[b] --> d1[d]
    a1 --> c1[c] --> d1
  end
  subgraph two["chain(a, [b, c], [d, e], f)"]
    a2[a] --> b2[b] --> d2[d] --> f2[f]
    a2 --> c2[c] --> e2[e] --> f2
  end
  subgraph three["cross_downstream([a, b], [c, d])"]
    a3[a] --> c3[c]
    a3 --> d3[d]
    b3[b] --> c3
    b3 --> d3
  end
```

```python
from airflow.sdk import DAG, chain, cross_downstream
from airflow.providers.standard.operators.empty import EmptyOperator

with DAG(dag_id="dependency_demo", schedule=None):
    a, b, c, d, e, f = (EmptyOperator(task_id=x) for x in "abcdef")
    chain(a, [b, c], [d, e], f)

    x, y, p, q = (EmptyOperator(task_id=n) for n in ("x", "y", "p", "q"))
    cross_downstream([x, y], [p, q])
```

**Reading trick:** `a >> b` returns `b`, so chains read left to right. `a << b >> c` means b→a and b→c.

With TaskFlow, passing a result creates the dependency: `load(transform(extract()))`.

### Counting tasks

- One operator instance or one `@task` **call** = one task. Calling a decorated function twice gives two tasks (`t`, `t__1`).
- A loop creates one task per iteration.
- Task groups are visual only and add no tasks.

---

## 3. Trigger rules

A task runs by default when **all direct upstream tasks succeeded** (`all_success`).

| Rule | Runs when |
|---|---|
| `all_success` | all upstream succeeded (default) |
| `all_failed` | all failed or upstream_failed |
| `all_done` | all finished, whatever the result → cleanup |
| `one_success` / `one_failed` | at least one, without waiting for the rest → alert |
| `none_failed` | nothing failed; skipped is fine |
| `none_failed_min_one_success` | nothing failed and at least one success → **join after branching** |
| `none_skipped` | nothing skipped |
| `always` | immediately, no dependency on upstream |

```python
from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator


@dag(schedule=None)
def branch_and_join():
    @task.branch
    def pick():
        return "full_load"          # task_id of the branch to follow

    full = EmptyOperator(task_id="full_load")
    delta = EmptyOperator(task_id="delta_load")
    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")

    pick() >> [full, delta] >> done


branch_and_join()
```

With the default rule `done` would be **skipped**, because `delta_load` is skipped and the skip cascades (verified).

---

## 4. Operators

| Type | Purpose | Examples |
|---|---|---|
| **Action** | Do something | `BashOperator`, `PythonOperator`, `SQLExecuteQueryOperator` |
| **Transfer** | Move data from system A to system B | `S3ToRedshiftOperator`, `GCSToBigQueryOperator` |
| **Sensor** | Wait until a condition is true | `FileSensor`, `PythonSensor`, `ExternalTaskSensor` |

| Operator | Remember |
|---|---|
| `PythonOperator` | Runs a Python callable: pass the function (`python_callable=f`), not the call `f()`. `@task` is its TaskFlow equivalent |
| `BashOperator` | Runs a command; non-zero exit code fails the task; exit code 99 skips it |
| `EmptyOperator` | Does nothing; groups dependencies |
| `TriggerDagRunOperator` | Starts another Dag |

Airflow 3 imports them from providers: `airflow.providers.standard.operators.python`. The old path `airflow.operators.python` still works in 3.4 through a compatibility layer; `airflow.operators.python_operator` is gone.

---

## 5. Sensors

```python
from airflow.sdk import DAG
from airflow.providers.standard.sensors.filesystem import FileSensor

with DAG(dag_id="wait_for_file", schedule="@daily"):
    FileSensor(
        task_id="wait",
        filepath="/data/input.csv",
        poke_interval=300,        # check every 5 minutes
        timeout=60 * 60 * 6,      # give up after 6 hours
        mode="reschedule",        # free the worker slot between checks
    )
```

| Parameter | Default | Meaning |
|---|---|---|
| `mode` | `poke` | `poke` holds a worker slot the whole time; `reschedule` frees it between checks |
| `poke_interval` | 60 s | Time between checks |
| `timeout` | **604800 s = 7 days** | Total waiting time, then the task fails |
| `soft_fail` | `False` | `True` = skipped instead of failed |
| `exponential_backoff` | `False` | Longer and longer waits |

```mermaid
flowchart TD
  Q{"How often do you check?"}
  Q -->|"every few seconds"| P["mode='poke'"]
  Q -->|"minutes or longer"| R["mode='reschedule'"]
  Q -->|"long wait and the operator supports it"| D["deferrable=True<br/>waits in the triggerer"]
```

**Which limit applies?** `timeout` counts from the first check, across all pokes and reschedules, and is **not** reset by retries. Exceeding it raises `AirflowSensorTimeout` and the sensor fails without retrying. `execution_timeout` limits one execution on the worker, and that failure can be retried.

**Where is the threshold?** The Airflow docs say *every second → poke, every minute → reschedule*. Astronomer material and candidate notes use **5 minutes** as the boundary. Exam questions tend to use clearly short or clearly long intervals.

**Sensor deadlock:** many `poke` sensors can occupy all worker slots, so the tasks that would satisfy them cannot start. Fix: `reschedule`, deferrable operators, a sensible `timeout`.

---

## 6. What the exam asks / traps

- [ ] `dag_id` is the only mandatory Dag parameter; `start_date` is **optional** in Airflow 3.
- [ ] `schedule_interval` no longer exists: `TypeError`. Use `schedule`.
- [ ] "Why is my Dag missing?" → `@dag` function not called.
- [ ] `[a, b] >> [c, d]` fails. `chain` pairs, `cross_downstream` connects everything.
- [ ] Dependencies do not pass data.
- [ ] Task arguments override `default_args`.
- [ ] Transfer operator = moves data; sensor = waits; `PythonOperator` = runs a Python callable.
- [ ] Sensor default timeout is 7 days, default mode is `poke`.
- [ ] `timeout` and `poke_interval` numbers are **seconds**. A `timeout` shorter than `poke_interval` is a configuration mistake: the sensor gives up at its second check.
- [ ] When `timeout` is exceeded, the sensor fails **without retrying**, even with `retries` set.
- [ ] Join after a branch needs `none_failed_min_one_success`.

## Sources
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/operators.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/sensors.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/taskflow.html
- https://www.astronomer.io/docs/learn/managing-dependencies
- https://www.astronomer.io/docs/learn/what-is-a-sensor
