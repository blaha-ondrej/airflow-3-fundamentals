# 4. UI, CLI and debugging

> Guide topics 4 (CLI), 5 (UI), 8 (debugging). CLI output was checked on Airflow 3.4.1; UI descriptions come from the Airflow and Astronomer documentation for 3.4.

---

## 1. Which view answers which question?

| Question | View |
|---|---|
| Is the environment healthy? How many Dags failed? | **Home** (health of the metadata database, scheduler, triggerer, Dag processor) |
| All Dags, their schedule, last run, tags, pause toggle | **Dags** list |
| How did a task behave over the last N runs? Which task keeps failing? | **Grid** (columns = runs, rows = tasks) |
| What depends on what? Which branch was taken? | **Graph** |
| Which task is the bottleneck? What ran in parallel? | **Gantt** (option inside one run in the grid) |
| On which days did runs fail over the year? | **Calendar** tab |
| What code did this run use? | **Code** tab, select a Dag version |
| What did the task print? Why did it fail? | Task instance → **Logs** |
| What did my Jinja template become? | Task instance → **Rendered Templates** |
| What did the task return? | Task instance → **XCom** |
| Who triggered or cleared this? | **Audit log / Events** |
| Data dependencies between Dags | **Assets** |
| Connections, variables, pools, providers | **Admin** |

```mermaid
flowchart TD
  Q{"What do you need?"}
  Q -->|"history of many runs"| G["Grid"]
  Q -->|"structure, dependencies"| R["Graph"]
  Q -->|"duration, overlap in one run"| N["Gantt"]
  Q -->|"pattern over months"| C["Calendar"]
  Q -->|"error message"| L["Task logs"]
```

**Gone since Airflow 2:** the *Tree* view (replaced by Grid already in 2.x) and the *Landing times* view. Old study material still lists them.

### UI behaviour worth knowing

| Action | Effect |
|---|---|
| **Pause** a Dag | No new scheduled runs. Tasks already running finish, their downstream tasks wait until the Dag is unpaused |
| **Trigger** a paused Dag | The run is created but stays queued until the Dag is unpaused |
| **Clear** a task | Runs it again as a new try; the finished Dag run goes back to `queued` |
| **Mark success/failed** | Changes the state only, no code runs |
| **Delete** a Dag | Removes its metadata (runs, task instances) from the database, **not the file**. If the file still exists, the Dag comes back after the next parse, without history |
| New Dag appears | **Paused** by default (`dags_are_paused_at_creation = True`) |

### How long until I see my change?

| Situation | Setting | Default |
|---|---|---|
| **New file** | `[dag_processor] refresh_interval` (Airflow 2: `[scheduler] dag_dir_list_interval`) | **300 s = 5 min** |
| **Changed file** | `[dag_processor] min_file_process_interval` | **30 s** |

`airflow standalone` with default settings picks up new files within seconds. `airflow dags reserialize` forces a parse.

---

## 2. CLI

### Commands from the guide

| Command | Purpose | Airflow 3 |
|---|---|---|
| `airflow db init` | Create the metadata database | **Removed** → `airflow db migrate` |
| `airflow db migrate` | Create or upgrade the schema | current |
| `airflow db reset` | **Delete everything** and rebuild | current |
| `airflow users ...` | Manage users | Only with the FAB auth manager provider. The default is the Simple auth manager |
| `airflow standalone` | All in one: database, components, admin user. Development only | current |
| `airflow info` | Version, executor, paths, system, tools, **installed providers** | current |
| `airflow version` | Version only | current |
| `airflow config list` | All configuration options | current |
| `airflow config get-value core executor` | One option | current |
| `airflow config lint` | Find Airflow 2 options that moved or disappeared | new |
| `airflow cheat-sheet` | List of common commands | current |
| `airflow variables` | `get`, `set`, `list`, `delete`, `import`, `export` | current |
| `airflow connections` | `add`, `get`, `list`, `delete`, `import`, `export`, `test` | current |
| `airflow tasks test` | Run one task without checking dependencies | current |
| `airflow webserver` | Start the UI | **Removed** → `airflow api-server` |
| `airflow dags backfill` | Create runs for past dates | **Removed** → `airflow backfill create` |

### Daily commands

```bash
airflow dags list
airflow dags list-import-errors          # why is my Dag missing?
airflow dags trigger my_dag --conf '{"country": "CZ"}'
airflow dags pause my_dag
airflow dags next-execution my_dag -n 3
airflow tasks list my_dag
airflow tasks test my_dag my_task 2026-01-01
airflow dags test my_dag 2026-01-01
airflow backfill create --dag-id my_dag --from-date 2026-01-01 --to-date 2026-01-05 --dry-run
```

With the Astro CLI, prefix with `astro dev run`: `astro dev run dags list`.

### `tasks test` versus `dags test`

| | `airflow tasks test` | `airflow dags test` |
|---|---|---|
| Runs | One task | The whole Dag, one run |
| Upstream dependencies | **Ignored** | Respected |
| Needs the scheduler | No | No |
| Records state | "Without recording its state in the database" (CLI help) | Yes, creates a Dag run |

**XComs and `tasks test`** — a listed exam objective:

- The task really executes, so its XCom **is pushed to the metadata database**.
- Testing a task that pulls from an upstream which never ran gives **`None`**, because no upstream XCom exists.
- ⚠ **Exam vs. 3.4.1:** candidate notes say the XCom stays and must be cleared by hand. In 3.4.1 it depends: if no run exists for that date, the command creates a temporary run and deletes it afterwards, **together with its XCom**. If a run for that date already exists, the XCom stays (verified both ways). The likely exam answer is "XComs are stored in the metadata database even when testing".

---

## 3. Debugging

### Dag does not appear

```mermaid
flowchart TD
  A["Dag missing in the UI"] --> B{"airflow dags list-import-errors<br/>shows an error?"}
  B -->|yes| C["Fix import or syntax error"]
  B -->|no| D{"File in the Dag bundle and<br/>not in .airflowignore?"}
  D -->|no| E["Move it or fix the pattern"]
  D -->|yes| F{"Contains the words<br/>airflow and dag?"}
  F -->|no| G["Safe mode skips it"]
  F -->|yes| H{"@dag function called<br/>at top level?"}
  H -->|no| I["Call it"]
  H -->|yes| J{"dag_id unique?"}
  J -->|no| K["Rename it"]
  J -->|yes| M["Wait for refresh_interval"]
```

**Two Dags with the same `dag_id`:** only one is shown and you cannot rely on which one. In a test on 3.4.1 one file won and the other was reported as an `AirflowDagDuplicatedIdException` import error. Older material says "a random one is shown, without an error".

### Dag appears but does not run

| Check | Detail |
|---|---|
| Paused? | New Dags are paused by default |
| `start_date` in the future? | Nothing is scheduled before it |
| `end_date` in the past? | No new runs |
| `schedule=None`? | Manual, API or trigger only |
| `max_active_runs` reached? | Older runs block new ones |
| Scheduler running? | Home page health |

### Task does not run or fails

| Symptom | Likely cause |
|---|---|
| Stuck in `scheduled` | No free pool slot, `parallelism` or `max_active_tasks` limit |
| Stuck in `queued` | No worker available |
| `upstream_failed` | Look at the upstream task, not this one |
| `skipped` | Branch, short-circuit, trigger rule |
| `ModuleNotFoundError` in the Dag | Package missing in the image: add it to `requirements.txt` |
| Everything slow, many sensors running | Sensors in `poke` mode hold the slots |

Limits: `parallelism` = 32 per scheduler, `max_active_tasks_per_dag` = 16, `max_active_runs_per_dag` = 16.

### Debug in the IDE

```python
from airflow.sdk import dag, task


@dag(schedule=None)
def debug_me():
    @task
    def add(a: int, b: int) -> int:
        return a + b

    add(1, 2)


dag_object = debug_me()

if __name__ == "__main__":
    dag_object.test()      # whole Dag in one process, breakpoints work
```

It needs an initialized metadata database and the file must be inside a configured Dag bundle.

### Spot the bug

```python
# broken: find four problems
from airflow import DAG
from airflow.operators.python_operator import PythonOperator

with DAG("daily report", schedule_interval="@daily"):
    t1 = PythonOperator(python_callable=print("hi"))
```

1. `airflow.operators.python_operator` no longer exists → `airflow.providers.standard.operators.python`.
2. `schedule_interval` → `schedule`.
3. A space in `dag_id` is not allowed.
4. `task_id` is missing. And `print("hi")` **calls** the function while parsing and passes `None`; pass the function itself.

---

## 4. What the exam asks / traps

- [ ] Grid = history, Graph = dependencies, Gantt = duration and overlap, Calendar = long-term pattern.
- [ ] Deleting a Dag in the UI does not delete the file.
- [ ] 5 minutes for new files, 30 seconds for changed files.
- [ ] `tasks test` ignores dependencies and does not record state; know the XCom effect.
- [ ] `airflow info` lists providers; `airflow version` does not.
- [ ] `airflow standalone` is for development only.
- [ ] `db init`, `webserver`, `dags backfill` are gone. If a question still offers `airflow db init` and no `db migrate`, it means "initialize the database".
- [ ] `db reset` destroys data; `db migrate` does not.
- [ ] Exports (`variables export`, `connections export`) contain database entries only, not environment variables.

## Sources
- https://airflow.apache.org/docs/apache-airflow/stable/ui.html
- https://www.astronomer.io/docs/learn/airflow-ui
- https://airflow.apache.org/docs/apache-airflow/stable/howto/usage-cli.html
- https://airflow.apache.org/docs/apache-airflow/stable/cli-and-env-variables-ref.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/debug.html
- https://airflow.apache.org/docs/apache-airflow/stable/faq.html
- https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html
- https://www.astronomer.io/docs/learn/debugging-dags
