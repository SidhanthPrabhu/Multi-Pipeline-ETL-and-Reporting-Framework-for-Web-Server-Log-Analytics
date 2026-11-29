# NASA Log ETL

One tool that runs the same ETL and the same three queries on the July and August 1995 NASA HTTP access logs with **four interchangeable pipelines: Apache Pig, Hadoop MapReduce, MongoDB and Apache Hive**. The user selects exactly one pipeline per run. Python only reads the raw logs in batches, hands the raw lines to the chosen engine, and writes the engine's results and run statistics to PostgreSQL. Each engine does all parsing, validation, counting and aggregation itself. A separate reporter shows the results and run metadata.

- **Q1 — Daily traffic** by date and HTTP status code
- **Q2 — Top 20 resources** by request count, with bytes transferred and distinct host counts
- **Q3 — Hourly HTTP errors** (status 400–599) with request counts, error rates, and distinct hosts that received errors

Every run stores two kinds of result rows, marked by `result_scope`:

| `result_scope` | Meaning |
| --- | --- |
| `batch` | The answer for one batch (`batch_id` 1, 2, …) |
| `final` | The **dataset-wide answer over every record processed in the run**, computed by the same engine, stored with `batch_id` = the last batch. Per-batch top-20 lists cannot be merged (a path ranked 21st in every batch can be first overall, and distinct hosts cannot be summed), so the engine computes the final answer itself. Its duration is stored as `runs.final_seconds` and is included in `runtime_seconds` |

An independent Python reference (used by tests only, never by a pipeline) verifies every engine. On the complete dataset, all four engines agree with the reference and with each other on every per-batch and final row across **3,461,613 records**, including **48 malformed records**. [Phase 2 results](docs/TEST_RESULTS.md) · [Phase 2 report (PDF)](docs/PHASE2_REPORT.pdf) · [Phase 1 design (PDF)](docs/PHASE1_DESIGN.pdf) · [Phase 1 report (PDF)](docs/PHASE1_REPORT.pdf) · [Demo guide](docs/DEMO_GUIDE.md)

## Repository layout

| Path | Contents |
| --- | --- |
| `nasa_etl/` | Command-line interface (with pipeline menu), downloader, validation, comparison and reporter |
| `nasa_etl/pipelines/` | The four engines: `queries.hql`/`final.hql` (Hive), Mongo aggregations, `pig/*.pig` (Pig Latin), and the Python launchers |
| `java/nasa/etl/` | Java source: the MapReduce jobs, the shared regex parser, and a small Pig loader that only splits lines |
| `nasa_etl/verification/` | Independent Python reference implementation |
| `config/` | Default connections, input paths and batch settings |
| `sql/schema.sql` | PostgreSQL schema (the table definitions) |
| `nasa_etl/db.py` | The PostgreSQL load code (writes runs, batches and results) |
| `run.sh`, `run.cmd` | One entry point: setup, preflight check, per-person demo segments, prepared shell, publish (`run.cmd` starts it from Windows) |
| `demo/` | The demo scripts, one per presenter, plus the all-hands segment |
| `scripts/` | Setup (`env.sh`, `setup_wsl.sh`, `manage.py`), benchmark, export, `publish.sh` and checkers |
| `data/samples/` | Small sample log |
| `data/raw/` | Official dataset URLs and checksums, plus logs downloaded on demand |
| `tests/` | Offline regressions and opt-in live tests |
| `docs/` | Phase 1 and Phase 2 documents, demo guide, test results |
| `results/` | Saved validation logs, experiment results and CSV exports |

Setup and runs generate local service data, staging files and validation output under `work/`.

## Quick start with `run.sh`

Everything below is also available through one file. It selects Java 8, the Hadoop configuration and the virtualenv and starts the databases itself, so you never source or export anything by hand.

```bash
bash run.sh setup        # first time only: tools, virtualenv, Hive/Pig/Hadoop, NASA logs, jar, databases
bash run.sh check        # preflight: PASS/FAIL per requirement
bash run.sh              # interactive menu (one entry per presenter)
bash run.sh p3           # run presenter P3's part of the demo, step by step (p1, p2, p3, p4)
bash run.sh shell        # a ready terminal for typing commands live
```

**Windows:** install WSL2 with Ubuntu once (`wsl --install -d Ubuntu-24.04` in an administrator PowerShell, restart, open Ubuntu once), then double-click `run.cmd` or run `run.cmd setup` from a terminal in this folder. It runs `run.sh` inside WSL and, because the Linux tools need a plain Linux path, works on a copy in the Linux home directory (`~/nasa-etl`). Do not run the Python code with native Windows Python.

Segments for the video are described in [docs/DEMO_GUIDE.md](docs/DEMO_GUIDE.md). `bash run.sh install-alias` adds an `nasa` alias to `~/.bashrc` (it deliberately does not force Java 8 on your other work).

## Setup (manual steps)

Linux only (tested on Ubuntu under WSL2 and native Ubuntu). The code uses Bash and Unix file locks, so do not use native Windows Python. The Hadoop-family engines (Hive, Pig, MapReduce) run in **local mode on Java 8** with a project-owned Hadoop configuration (no HDFS or YARN).

Work in a copy whose path has **no spaces** (Hive's metastore setup requires it):

```bash
project_dir=$(mktemp -d "$HOME/nasa-etl.XXXXXX")
cp -a . "$project_dir/"
cd "$project_dir"
```

1. **Tools.** You need Python 3.11.4+ with `venv`, an OpenJDK 8 JDK (with `javac`), PostgreSQL server binaries (no system service is needed), MongoDB 7 or newer with `mongosh`, and `gpg`/`gawk` for the optional checks. On Ubuntu 22.04 or 24.04, `bash scripts/setup_wsl.sh` installs everything with APT. On other systems install them yourself and use `--skip-system`.
2. **Environment, in every new terminal.** Shell start-up files often export Java 11 or a Hadoop configured for YARN. This file selects Java 8 and the project's Hadoop configuration. Set `NASA_JAVA8` (a JDK 8 directory), `NASA_HADOOP_HOME` (a Hadoop 3.3.6 install) and `NASA_EXTRA_PATH` (extra directories such as MongoDB's `bin`) if yours are elsewhere.

   ```bash
   source scripts/env.sh
   ```
3. **Setup.** Creates the virtual environment, downloads and checksum-verifies Hive 3.1.3 and Pig 0.18.0 (and Hadoop 3.3.6 when `NASA_HADOOP_HOME` is not set), builds the Java jar, and starts PostgreSQL (private instance on port 55432) and MongoDB.

   ```bash
   bash scripts/setup_wsl.sh --skip-system
   source .venv/bin/activate
   ```
4. **Data.** Download and verify the official logs (SHA-256 pinned):

   ```bash
   python -m nasa_etl.download_data
   ```

`python scripts/manage.py start` (re)starts the databases and applies `sql/schema.sql`. Run it first whenever the machine was restarted. Edit `.env` for connection settings and `config/default.yaml` for input files, batch size and engine settings. `python scripts/manage.py build` rebuilds the Java jar after editing `java/`.

## Run a pipeline

Without `-p` on a terminal, the tool shows a menu and you select the pipeline:

```bash
python -m nasa_etl -i data/raw/NASA_access_log_Jul95 -b 10000 --max-batches 2
```

```
Select a pipeline:
  1) Apache Pig  [pig]
  2) Hadoop MapReduce  [mapreduce]
  3) MongoDB  [mongo]
  4) Apache Hive  [hive]
```

Or name it directly (`pig`, `mapreduce`, `mongo` or `hive`):

```bash
python -m nasa_etl -p pig -i data/raw/NASA_access_log_Jul95 -b 10000 --max-batches 2
python -m nasa_etl -p mapreduce -b 1000000      # full July + August in 4 batches
```

The batch size is the number of input records per batch. Batch IDs start at 1, a short final batch counts, and the average batch size is the total records divided by the non-empty batches. The run time covers reading the input until the last result row is committed to PostgreSQL (downloads, installation, jar building and report rendering are excluded). After a run, the report prints automatically (use `--no-report` to skip it).

## View and compare results

```bash
python -m nasa_etl.report --run-id 12                 # execution metadata, FINAL tables, then every batch
python -m nasa_etl.report --run-id 12 --batch-id 2    # only one batch (no final tables)
python -m nasa_etl.report --latest-batch --max-rows 5
python -m nasa_etl.compare_runs 12 13 14 15           # all runs must match the first, row for row
```

The **Execution metadata** table lists, per batch: pipeline, query name, run ID, batch ID, batch size, malformed count, process seconds, run runtime (including the final step), final-step seconds and the average batch size. Query the database directly with `psql` against the `runs`, `batches`, `q1_daily_traffic`, `q2_top_resources` and `q3_hourly_errors` tables; every row carries `pipeline_name`, `run_id`, `batch_id` and `recorded_at`.

## Validate

```bash
python -m nasa_etl.validate --sample                       # sample, edge cases (single and multi-batch) and empty input
python -m nasa_etl.validate --nasa --batch-size 1000000    # both official traces, all four engines
python -m nasa_etl.validate --nasa --batch-size 10000 --max-batches 2 --engines pig mapreduce
```

Validation runs the engines in the order mongo, hive, pig, mapreduce (or the order given to `--engines`) and checks every stored row and batch statistic against the independent reference, including the dataset-wide final rows. Extra checks against the archived outputs:

```bash
python scripts/check_whole_period.py --run-id 12 13 14 15  # final rows == results/full_nasa/whole_period/*.csv
LC_ALL=C gawk -f scripts/check_q1.awk results/phase2/exports_e1/q1_daily_traffic.csv data/raw/NASA_access_log_Jul95 data/raw/NASA_access_log_Aug95
```

(`LC_ALL=C` is required because 18 real log lines are not valid UTF-8.)

## Experiments

`scripts/benchmark.py` repeats full runs with the same input and batch size for every engine, rotates the engine order, verifies every run against the reference, and records total runtime and the runtime without the final step. The protocol and results are in [docs/TEST_RESULTS.md](docs/TEST_RESULTS.md).

```bash
python scripts/benchmark.py --batch-sizes 1000000 --repeats 3
python scripts/benchmark.py --batch-sizes 250000 500000 3461613 --repeats 1
python scripts/export_results.py --run-id 12 --run-id 13 --output results/phase2/export
```

## Run the tests

```bash
python -m unittest discover -v   # offline suite; live tests are opt-in
```

With the services running, enable the live tests:

```bash
python scripts/manage.py start
ETL_TEST_POSTGRES=1 ETL_TEST_INTEGRATION=1 ETL_TEST_HIVE=1 ETL_TEST_PIG=1 ETL_TEST_MAPREDUCE=1 python -m unittest discover -v
```

Single tests, for example:

```bash
python -m unittest -v tests.test_review.ReviewTests.test_native_regexes_match
python -m unittest -v tests.test_core.CoreTests.test_menu_selects_each_pipeline_and_reprompts
ETL_TEST_PIG=1 python -m unittest -v tests.test_integration.PigTests
```

GitHub Actions runs only the offline tests (no Hadoop on the runners). The live tests cover all four engines with boundary records (bare carriage returns, bytes above 0x7F, blank and malformed lines).

## Design notes

- **One regex, four copies.** The same regular expression is written in HiveQL, MongoDB's `$regexFind`, Pig Latin and Java. A test asserts that the four texts are identical.
- **Malformed lines** are counted and reported per batch and per run, never dropped silently. A line is malformed if it does not match, contains NUL or SOH, or has an impossible calendar date. A missing or `-` byte count becomes 0.
- **What Python does.** It slices lines into batches, writes a raw chunk (Pig, MapReduce), a Base64-framed chunk (Hive) or raw-line documents (MongoDB), starts the engine, and reads its result files. It never parses fields. Base64 and the raw documents are lossless containers for the unparsed line, used because Hive's and MongoDB's readers would otherwise split or re-encode lines.
- **Latin-1.** 18 official lines contain bytes that are not valid UTF-8, so all engines decode the raw bytes as ISO-8859-1 (one byte, one character) so they group paths identically.
- **Q2 tie-break:** request count descending, then resource path ascending (code-point order). **Q3 error rate** is computed as a double by the engine and rounded once to six decimals in PostgreSQL.
