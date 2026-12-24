# MetricsServiceAPI

Follows a shop's PostgreSQL database through its log, keeps the history in a small warehouse,
and serves revenue and customer metrics from it. A pipeline scheduled by Airflow does the
copying, and FastAPI answers the questions.

Python 3.12, PostgreSQL 16, Airflow 3.4. Everything runs with Docker Compose.

```
shop database --log--> staging --> dim_customer, fact_orders --> FastAPI
   (wal2json)          (changes in     (history of every            (cached answers)
                        commit order)   customer)
             `-------------- Airflow, every 15 minutes --------------'
```

- **Reading the log.** The pipeline reads a logical replication slot, so it sees every committed
  change, including deletes, and the shop's tables need no extra columns. Changes and the log
  position are saved in one transaction. After a crash nothing is lost or copied twice.
- **History.** `dim_customer` has one row per version of a customer (SCD type 2). An order
  belongs to the version that was valid when it was placed.
- **API.** Revenue per day and region, monthly cohorts, top customers, and the health of the
  pipeline. Fields are described at `/docs`.

## Results

The orders are real: [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii),
44,876 invoices of a British online shop from December 2009 to December 2011. All numbers are
from one Apple M3 laptop with everything in Docker.

**Is the history right?** The shop wrote 33,657 orders at full speed while the pipeline kept
loading. Afterwards every customer version and every order was compared with a plain Python
reference that shares no code with the pipeline.

| | |
| --- | ---: |
| Loads while the shop was writing | 665 |
| Time per load, median / slowest | 52 / 84 ms |
| Customers / versions of them | 5,942 / 8,113 |
| Differences from the reference | **0** |

**How fast is the API?** The warehouse was filled with the same orders 25 times over: 1.12 million orders
and 227,000 customer versions, copied from the log at 65,831 changes per second. One API process,
10 seconds per row, no failed requests.

| Question | Cache | Clients | Requests/s | p50 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| daily revenue | off | 1 | 24 | 42.2 ms | 45.1 ms | 48.3 ms |
| daily revenue | off | 32 | 582 | 53.7 ms | 66.3 ms | 71.5 ms |
| revenue by region | off | 1 | 11 | 91.7 ms | 99.3 ms | 106 ms |
| revenue by region | off | 32 | 314 | 100 ms | 113 ms | 138 ms |
| cohorts | off | 1 | 1 | 680 ms | 785 ms | 785 ms |
| cohorts | off | 32 | 48 | 691 ms | 729 ms | 729 ms |
| top customers | off | 1 | 1 | 824 ms | 987 ms | 987 ms |
| top customers | off | 32 | 38 | 818 ms | 852 ms | 853 ms |
| daily revenue, random dates | off | 8 | 38 | 168 ms | 378 ms | 527 ms |
| daily revenue, random dates | off | 32 | 38 | 752 ms | 1175 ms | 1396 ms |
| daily revenue | 60 s | 32 | 2,522 | 11.6 ms | 24.3 ms | 26.0 ms |
| revenue by region | 60 s | 32 | 3,406 | 8.4 ms | 20.9 ms | 22.9 ms |
| cohorts | 60 s | 32 | 1,290 | 19.3 ms | 33.6 ms | 36.3 ms |
| top customers | 60 s | 32 | 3,360 | 7.9 ms | 20.6 ms | 21.9 ms |

Without the cache, 32 clients asking the same question still share one query. The "random dates" rows
show what happens when every question is different: about 38 answers per second, and the database is the limit.

Raw files: [results](results). To repeat: `scripts/measure.py`, then `scripts/load_test.py`.

## Checked and not checked

- Checked: 20 random sequences of inserts, updates and deletes, cut into random batches, with a
  crash after a quarter of the reads. The warehouse always matches the reference.
- Checked: Airflow ran the DAG by hand and on its schedule while orders came in, and CI
  runs it again on every pull request. One scheduled run failed for real, because a test on the same
  server had removed the pipeline's place in the log. The task retried three times, then wrote an alert.
  The names are now separate for each database.
- Not checked: table changes in the shop, more than one API process, or days of running.

## How to run

```bash
docker compose --profile airflow up -d --build     # API on :8000, Airflow on :8080
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt
make shop                                          # real orders, five a second (45 MB download)
make load                                          # or wait for Airflow
curl localhost:8000/metrics/revenue/by-region
make test lint
```

`make up` starts everything except Airflow, which needs about 1.4 GB of memory. `make down` deletes the data.

## Limitations

- The data has no customer segments. The replay makes them from what a customer has spent so far, so
  segments and most customer changes are made up by a rule. The orders and countries are real.
- The API and Airflow have no login. The ports are open only to your own machine.
- The cache belongs to one process. With several, "invalidate" would reach only one of them.
- If the pipeline stops, the shop's database keeps its log until the disk is full. Watch the slot.
- Staging is never cleaned up. An emptied table or a removed column stops the pipeline until a new snapshot.

## What I learned

- Changes have an order, and timestamps don't keep it. My first loader kept only "the latest change" and
  asked "what is newer than this time?". Two changes to one customer in the same batch gave two
  current versions. Now each change has a number.
- Random tests with crashes found what I would not have written a test for: after a crash, a small batch moved
  the saved position backwards and the next one was copied twice.
- "Seven rows" is not "seven days". The moving average was wrong on every day after a gap.
- A health check should look at the pipeline, not at the age of the data. Otherwise a quiet night looks like
  a failure.
