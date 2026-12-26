# 3. Scheduling and Dag runs

> Guide topics 6 (scheduling) and 7 (Dag runs). All run counts below were produced by a real Airflow 3.4.1 scheduler, not derived on paper.

---

## 1. Values for `schedule`

| Value | Meaning |
|---|---|
| `None` | Only manual, API or triggered runs. **The default in Airflow 3** |
| `"0 14 * * *"` | Cron expression |
| `"@daily"` and other presets | Shortcut for cron |
| `timedelta(hours=6)` | Fixed distance between runs |
| `"@once"` | Exactly one run |
| `"@continuous"` | Next run starts when the previous one ends (needs `max_active_runs=1`) |
| `[Asset("orders")]` | When the asset is updated |
| Timetable object | Anything cron cannot express |

| Preset | Cron |
|---|---|
| `@hourly` | `0 * * * *` |
| `@daily` (`@midnight`) | `0 0 * * *` |
| `@weekly` | `0 0 * * 0` (Sunday midnight) |
| `@monthly` | `0 0 1 * *` |
| `@quarterly` | `0 0 1 */3 *` |
| `@yearly` | `0 0 1 1 *` |

---

## 2. Cron in one minute

```text
 ┌──────── minute        0-59
 │ ┌────── hour          0-23
 │ │ ┌──── day of month  1-31
 │ │ │ ┌── month         1-12
 │ │ │ │ ┌ day of week   0-6  (0 = Sunday, 7 also works)
 * * * * *
```

| Goal | Cron |
|---|---|
| Every day at 14:30 | `30 14 * * *` |
| Every 15 minutes | `*/15 * * * *` |
| Every 3 hours, Monday to Friday | `0 */3 * * 1-5` |
| 09:00 on the first day of the month | `0 9 1 * *` |
| 06:00 on the 1st and 15th | `0 6 1,15 * *` |
| Every 15 minutes between 8:00 and 9:59 | `*/15 8-9 * * *` |
| Midnight on the first Monday of the month | `0 0 * * MON#1` |

**Traps**
- `* 14 * * *` runs **60 times**, every minute from 14:00 to 14:59. You want `0 14 * * *`.
- `*/2 * * * *` is every 2 **minutes**; every 2 hours is `0 */2 * * *`.
- If both day fields are set, cron uses **OR**: `0 0 1 * 1` = the 1st of the month *and also* every Monday.
- Cron and dates are evaluated in the Dag's time zone, **UTC** by default.

---

## 3. When does a run start? (the main Airflow 3 change)

```mermaid
flowchart TB
  subgraph AF3["Airflow 3 default: CronTriggerTimetable, @daily"]
    direction LR
    a1["Jan 2 00:00<br/>run starts"] --> a2["logical_date = Jan 2<br/>interval start = end = Jan 2 00:00"]
  end
  subgraph AF2["Airflow 2 default: CronDataIntervalTimetable, @daily"]
    direction LR
    b1["Jan 2 00:00<br/>run starts"] --> b2["logical_date = Jan 1<br/>interval = Jan 1 00:00 to Jan 2 00:00"]
  end
```

| | Airflow 3 default | Airflow 2 behaviour |
|---|---|---|
| Timetable for a cron string | `CronTriggerTimetable` | `CronDataIntervalTimetable` |
| `logical_date` of the run that starts on Jan 2 | **Jan 2** | Jan 1 |
| First run with `start_date` = Jan 1, midnight | **at Jan 1 00:00** | after the interval ends, Jan 2 00:00 |
| Data interval | Zero width | The previous period |
| Switch | `[scheduler] create_cron_data_intervals = False` | `True` |

To process "yesterday" in the default mode, compute it from `logical_date`, or choose the interval timetable:

```python
from datetime import datetime

from airflow.sdk import CronDataIntervalTimetable, dag, task


@dag(
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=datetime(2026, 1, 1),
)
def full_day_window():
    @task
    def show(data_interval_start=None, data_interval_end=None):
        print(f"process {data_interval_start} to {data_interval_end}")

    show()


full_day_window()
```

### Dates that sound alike

| Name | Meaning |
|---|---|
| Dag `start_date` | Earliest scheduled run. **Not** the time when something physically started |
| Dag run start date | When the run really began |
| `logical_date` | The moment the run stands for (`execution_date` in Airflow 2) |
| `run_after` | Earliest time when the run may start |
| `run_id` | For example `scheduled__2026-01-02T00:00:00+00:00`; other prefixes are `manual__`, `backfill__`, `asset_triggered__` |

---

## 4. Counting runs

### Method

1. List the schedule ticks **from `start_date` to `end_date` or now, both ends included**.
2. `catchup=True` → one run per tick. `catchup=False` → only the **latest** tick.
3. Interval timetable (Airflow 2 style) → drop the period that has not finished yet.

### Measured results

The Dags were first switched on on **26 December at 22:28 UTC**. `start_date` is 21 December 00:00 unless stated otherwise.

| Dag | Runs created immediately | Logical dates |
|---|---|---|
| `@daily`, `catchup=False` | **1** | Dec 26 |
| `@daily`, `catchup=True` | **6** | Dec 21, 22, 23, 24, 25, 26 |
| `@daily`, `catchup=True`, `end_date` Dec 24 | **4** | Dec 21–24 |
| `@daily`, `catchup=False`, `end_date` Dec 24 | **0** | The schedule is already over |
| `@daily`, `catchup=True`, `start_date` Dec 23 **06:00** | **3** | Dec 24, 25, 26. The tick on Dec 23 is before `start_date` |
| `@daily`, no `start_date` | **0** now | The first one at the next midnight |
| `@daily`, no `start_date`, `catchup=True` | Import error | `start_date is required when catchup=True` |
| `timedelta(days=1)`, `catchup=True` | **6** | Dec 21–26 |
| `timedelta(days=1)`, `catchup=False` | **1** | The moment it was switched on |
| `CronDataIntervalTimetable("@daily")`, `catchup=True` | **5** | Dec 21–25, the last interval is still open |
| `CronDataIntervalTimetable("@daily")`, `catchup=False` | **1** | Dec 25 |
| `@once` | **1** | |
| `None`, or `start_date` in the future | **0** | |

```mermaid
timeline
  title @daily, start_date Dec 21, switched on Dec 26 at 22:28
  Dec 21 : catchup True
  Dec 22 : catchup True
  Dec 23 : catchup True
  Dec 24 : catchup True
  Dec 25 : catchup True
  Dec 26 : catchup True : catchup False
```

### Pausing and unpausing later

An active Dag was paused, three schedule ticks passed, then it was unpaused (measured with a per-minute Dag):

| `catchup` | New runs after unpausing |
|---|---|
| `True` | **3**, one per missed tick |
| `False` | **1**, only the latest tick |

A detail outside the exam: with only two missed ticks the `catchup=False` Dag created both runs in two tests. For counting questions use the rule "only the latest".

### Try it

```python
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

for name, catchup in (("count_catchup", True), ("count_no_catchup", False)):
    with DAG(
        dag_id=name,
        schedule="@weekly",
        start_date=datetime(2026, 11, 1),
        catchup=catchup,
    ) as dag:
        EmptyOperator(task_id="t")
    globals()[name] = dag
```

Predict the numbers, unpause both Dags and compare.

---

## 5. Backfill

Backfill creates runs for a past range **independently of `catchup`**.

```bash
airflow backfill create --dag-id my_dag \
    --from-date 2026-01-01 --to-date 2026-01-05 \
    --reprocess-behavior failed --max-active-runs 3 --dry-run
```

- Both ends are **inclusive**: a daily Dag gives **5** runs here (verified with `--dry-run`).
- Available from the **CLI, UI (Trigger → Backfill) and REST API**.
- Needs a time-based schedule.

| `--reprocess-behavior` | UI name | Existing runs |
|---|---|---|
| `none` (default) | Missing Runs | Left alone |
| `failed` | Missing and Errored Runs | Failed ones run again |
| `completed` | All Runs | Failed and successful ones run again |

| | Catchup | Backfill | Clear |
|---|---|---|---|
| Started by | Scheduler | You | You |
| Creates new runs | Yes | Yes | No, repeats existing ones |
| Range | `start_date` to now | You choose | Selected runs or tasks |

---

## 6. Dag run states and limits

`queued → running → success / failed`

- `max_active_runs` (16): further runs wait as `queued`.
- `depends_on_past=True`: a task waits until the same task in the previous run succeeded or was skipped.
- `dagrun_timeout` fails a run that takes too long.
- `max_active_runs=1` is the simple way to prevent overlapping runs.

---

## 7. What the exam asks / traps

- [ ] Default `catchup` is **False**, default `schedule` is **None**, default `start_date` is **None**.
- [ ] With `catchup=False` you still get **one** run right after unpausing, if a tick already passed.
- [ ] Both `start_date` and `end_date` count as valid ticks.
- [ ] A `start_date` later in the day than the cron time skips that day.
- [ ] First run: **at** `start_date` in Airflow 3, one period later in Airflow 2. Look for hints of the version or of `create_cron_data_intervals`.
- [ ] `catchup=False` does not block backfills.
- [ ] Never use `datetime.now()` as `start_date`.
- [ ] `@weekly` is Sunday midnight, not Monday.
- [ ] `schedule` accepts cron, preset, `timedelta`, assets, a timetable or `None`. It does **not** accept a plain number or `"daily"`.

## Sources
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html
- https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/cron.html
- https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html
- https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html
- https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timezone.html
- https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html
