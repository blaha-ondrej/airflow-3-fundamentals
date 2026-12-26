# Apache Airflow 3 Fundamentals: exam overview

> As of 26 December 2026. Unofficial study notes. Two topic lists exist and neither is complete on its own:
> 1. Astronomer's **certification page** lists the current Airflow 3 topics, in one line each.
> 2. Astronomer's **study guide PDF** is detailed, but it was last updated on **1 September 2023 and describes the Airflow 2 exam**.
>
> These notes use the PDF's outline and answer it for Airflow 3. No Airflow 3 edition of the PDF was found.

## Facts

| | |
|---|---|
| Questions | 75, multiple choice (some with several correct answers) |
| Time | 60 minutes, so about 48 seconds per question |
| Pass mark | 70 % = 53 of 75 |
| Price | USD 150 |
| Language | English |
| Validity after enrolment | 30 days to take the exam |
| Recommended experience | 3+ months with Airflow |
| Preparation course | Airflow 101 learning path on Astronomer Academy (free) |
| Topic weights | Not published. The weights in `quiz.html` are an estimate |

The PDF says the questions are drawn at random from a pool of 90+, so two attempts differ. That statement is from 2023.

## Topics and where to find them

| # | Topic in the guide | Also on the current page? | Chapter |
|---|---|---|---|
| 1 | Airflow use cases | Yes | `01` §1 |
| 2 | Airflow concepts: components, Dag run, provider, executor, task lifecycle, valid ways to define a Dag | Yes (architecture components) | `01`, `02` §1 |
| 3 | Dependencies | Yes | `02` §2 |
| 4 | CLI | Yes | `04` §2 |
| 5 | UI | Yes | `04` §1 |
| 6 | Dag scheduling | Yes | `03` |
| 7 | Dag runs (counting them) | Yes | `03` §4 |
| 8 | Debugging | Yes | `04` §3 |
| 9 | XComs | Yes, basics | `05` §2 |
| 10 | Operators | Yes, basic operators | `02` §4 |
| 11 | Best practices | Not listed separately | `05` §6 |
| 12 | Connections | Yes, basics | `05` §4 |
| 13 | Tasks (counting them) | Under Dag writing | `02` §2 |
| 14 | Sensors | Yes, basics | `02` §5 |
| 15 | Variables | Yes, basics | `05` §3 |

## ⚠ Old guide (Airflow 2) versus Airflow 3

Learn the right-hand column. Recognise the left one, because it appears in older practice tests.

| In the 2023 guide or older material | Airflow 3 |
|---|---|
| `schedule_interval` | **`schedule`**. The old name raises `TypeError` |
| `start_date` is needed | **Optional**, default `None`. Required only with `catchup=True` |
| `catchup` defaults to `True` | Defaults to **`False`** |
| A daily run starts **after** its interval ends | A cron run starts **at** its logical date (`CronTriggerTimetable`) |
| `execution_date` | **`logical_date`**; `execution_date`, `next_ds`, `prev_ds`, `yesterday_ds`... were removed from the context |
| `airflow db init` | **`airflow db migrate`** |
| `airflow webserver`, "webserver" | **`airflow api-server`**, "API server" |
| `airflow users` | Only with the FAB auth manager; the default is the Simple auth manager |
| `airflow dags backfill` | **`airflow backfill create`**, also in the UI and REST API |
| Scheduler parses the Dag files | A separate **Dag processor** parses them from **Dag bundles** |
| Workers access the metadata database | Workers use the **Execution API** of the API server |
| `dag_dir_list_interval` (300 s) | `[dag_processor] refresh_interval` (300 s) |
| Tree view, Landing times view | Gone. **Grid**, Graph, Gantt, Calendar |
| Scheduler/webserver as the main components | Scheduler, Dag processor, API server, metadata database, Dag bundle |
| SequentialExecutor as default | Removed. **LocalExecutor** is the default |
| SLA (`sla=`) | Removed. Deadline alerts replace it |
| SubDAGs | Removed. Use TaskGroups |
| Datasets | **Assets** |
| `airflow.operators.python_operator` | `airflow.providers.standard.operators.python` |
| `from airflow import DAG` | `from airflow.sdk import DAG` (the old import still works) |
| `xcom_pull(key=...)` searches all tasks | Searches only the current task; pass `task_ids` |
| `Variable.get("x", default_var=...)` | `Variable.get("x", default=...)` from `airflow.sdk` |
| `concurrency` (Dag parameter) | `max_active_tasks` |

## What candidates report

These are **personal experiences**, not documentation. I checked each technical claim.

| Report | Source | Check against 3.4.1 |
|---|---|---|
| Executor role, default time zone UTC, refresh intervals, purpose of transfer operators, sensor defaults and environment-variable connections were asked | Michael Salata, Dec 2025 | Facts are correct |
| "How many runs happen after unpausing?" is a frequent style, with `start_date`, `end_date`, `schedule` and `catchup` varied | the same | Practise `03` §4 |
| Differences between Airflow 2 and 3 are emphasised | the same | See the table above |
| `airflow db init` and `airflow users create` are listed as commands to know | the same | ❌ Not in Airflow 3 core. Know them as history |
| `airflow dags backfill --start-date --end-date` | the same | ❌ Removed → `airflow backfill create --from-date --to-date` |
| `dag_dir_list_interval` controls new files | the same | ⚠ Renamed to `[dag_processor] refresh_interval`, same default |
| "Airflow 3 runs at the start of the interval" | the same | ⚠ Useful shortcut. Precisely: with the default timetable the interval has zero width |
| "A Dag run is success if its last task succeeds" | the same | ⚠ All **leaf** tasks must be success or skipped |
| Connections: enter the password and click Test | the same | ⚠ Testing is disabled by default |
| XComs from `tasks test` stay in the database | the same | ⚠ Only if a run for that date exists, see `04` §2 |
| XCom limit on MySQL is 64 KB | the same | ⚠ Airflow 2 value. The current Astronomer guide gives 64 MiB by default for Airflow 3 |
| Scheduling causes the most confusion: `start_date` + `schedule`, `catchup`, logical date | Gabriel Henrique, exam in Oct 2025 | Matches the guide |
| Break things on purpose: switch `catchup` on, change `start_date` | the same | Good exercise for this repo |
| In multi-select questions there is more than one correct answer | Michael Salata | Exam format, not verifiable here |

A search for Reddit threads about this exam found nothing specific.

## Study plan (about two weeks, 45–60 minutes a day)

| Day | Do |
|---|---|
| 1 | This page, then chapter `01`. Flashcards T1 |
| 2–3 | Chapter `02`. Rewrite one Dag in all three styles. Quiz T2 |
| 4–6 | Chapter `03`. Create the counting Dags and compare with the table. Quiz T3 |
| 7–8 | Chapter `04`. Run every command once with `astro dev run ...`. Quiz T4 |
| 9–10 | Chapter `05`. Create a connection in `.env` and check that the UI does not show it. Quiz T5 |
| 11 | "Wrong answers only" in all topics |
| 12 | Exam simulation 1, then re-read the weak chapters |
| 13 | Exam simulation 2. Target: 80 % or more |
| 14 | The Airflow 2 → 3 table and the checklists at the end of each chapter |

**Time tactics:** first pass without stopping, flag every run-counting question, return to them at the end.

## Files

| File | Content |
|---|---|
| `01`–`05` | Theory with diagrams, code and checklists |
| `quiz.html` | Quiz by topic, flashcards, simulation 75 questions / 60 minutes. Open it in a browser |
| `data/*.json` | Questions and flashcards |
| `tools/build_quiz.py` | Rebuilds `quiz.html` after a change in the data |
| `tools/check_code.py` | Checks the code samples inside an Airflow container |

## Sources
- Certification page: https://www.astronomer.io/certification/
- Study guide PDF (Airflow 2, 2023): https://www.astronomer.io/uploads/Apache-Airflow-Fundamentals-Study-Guide.pdf
- Upgrade guide: https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html
- Candidate, Michael Salata: https://dev.to/michael_salata/the-nofluff-cheatsheet-for-the-airflow-3-fundamentals-4j76
- Candidate, Gabriel Henrique: https://gabrielh.dev/articles/airflow-3-fundamentals.html
