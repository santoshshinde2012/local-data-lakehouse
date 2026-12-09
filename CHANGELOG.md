# Changelog

Notable changes, newest first. Dates are when the change was verified. Each entry links its PR.

## 2026-10-05: graph engine re-check (PR #19)

- `docs/graph/research.md`: the DuckPGQ row now follows DuckDB's graph-queries guide (not available on DuckDB 1.5.x;
  use v1.4.4), and the PostgreSQL 19 SQL/PGQ row cites the Beta 4 release notes (revert shipped 2026-09-24).
  Both sources are added to the Sources list.

## Unreleased: GitHub Actions turned off

- GitHub Actions is disabled; the CI badge and Dependabot's github-actions entry are removed. `ci.yml` stays as an
  input to the lineage extractor only. Article mentions are removed from the README, the DAG docstring and the eval wording.

## Unreleased: repo structure cleanup

- `config/catalog.md` moved to `docs/catalog.md` and `MIGRATION.md` to `docs/migration.md`.
  This changelog was split out of the migration guide. Added `SECURITY.md`, `CODE_OF_CONDUCT.md`, `.editorconfig`,
  and issue and pull-request templates; `.gitignore` gaps filled.
- The end-to-end architecture diagram is a Mermaid block in `docs/demo/README.md`; the PNG, its `.mmd` source and
  `mermaid-render.json` are removed. `docs/churn-gold-sufficiency.md` is merged into `docs/renewal-features.md`.
- `.github/dependabot.yml`: weekly grouped updates for the Python locks, Docker images.
- Every step re-run at `59b08b6` on 2026-10-03 (all 27 exited 0): `docs/graph/results/docker-e2e.md` and the
  Airflow screenshots come from that run. `scripts/graph_evidence.py` parses Airflow 3 task-state lines again.
- `docs/benchmarks.md`: every measured timing in one place (start-up, steps, DAG runs, tests, a Trino query,
  graph tools, memory, disk, CI), with the machine and date.
- Snapshots: headless screenshots of Airflow (DAGs, runs, a run's tasks), Trino, Lakekeeper, RustFS and the graph
  view in `docs/demo/img/`, captioned in `docs/demo/README.md#snapshots`. The Airflow run screenshots now use
  kebab-case names (`airflow-runs-*.png`).
- Docs polish: stale statuses and numbers in `docs/graph/` (status table, recorded runs, research decisions),
  links to merged branches, and the Airflow port note.

## 2026-10-03: sample customer, naming and docs (PR #16)

- **Sample customer:** the worked-example customer is now `sub_santosh` across the generator, fixtures, graph, tools, evals, tests and docs.
  The golden values are unchanged.
- **Naming:** one lowercase-kebab convention for docs, checked by `make docs-check` (T0 and CI).
- **Docs:** README rewrite; new `docs/reference.md`, `docs/renewal-features.md`, `docs/airflow.md` and `docs/troubleshooting.md`.
  `RESULTS.md`, the demo excerpts and the graph evidence were re-captured from an empty-volume run on 2026-10-03.
- **Fixes:** `pipelines/airflow_wait.sh` reads `AIRFLOW_API_PORT` from `.env`; `make graph-e2e` recreates `ldl-graph` so its single-file mounts are current.

## 2026-10-02: local-first stack

PR #13, branch `feat/local-first-stack-2026`. Upgrade steps: [docs/migration.md](docs/migration.md).

- **Stack:** Lakekeeper v0.13.6 REST catalog on Postgres 18.6; RustFS 1.0.0 (default) or SILO
  RELEASE.2026-09-16T00-00-00Z (`STORE=silo`); `lakehouse-init` (curl 8.22.0); profiles `light`
  (no JVM), `full` (+ Spark 4.1.3), `trino` (+ Trino 483). Every image pinned by tag + digest.
- **Engines:** Spark 4.1.3 (Scala 2.13, Java 21) + Iceberg 1.12.0 with `S3FileIO`; host DuckDB 1.5.6,
  PyIceberg 0.12.0, Polars 1.44.2, pyarrow 25.0.1 (`requirements.txt`, hash-locked, uv).
- **Security:** no secrets in tracked files; vended credentials; non-root containers; Airflow behind a
  socket proxy with generated secrets.
- **Airflow 3.3.2** overlay (was 2.10.4).
- **Graph:** PyIceberg REST catalog (was `SqlCatalog` on the JDBC tables); Postgres read-only role removed.
- **Graph dependencies:** `ldl-graph` on python 3.12.15; ladybug 0.21.2, sqlglot 30.21.0, pydantic-ai-slim
  2.53.0, openai 3.23.0; the local Spark harness on pyspark 4.1.3 + Iceberg 1.12.0 (was 3.5.3 / 1.6.1),
  psycopg2 removed from every lock.
- **Tests and CI:** T0–T3 tiers; CI on Node 24 actions (checkout@v7, setup-python@v7, setup-java@v6), uv 0.12.22, pyspark 4.1.3 parity on Java 21;
  the Retention Radar step uses radar `main` (v2 reader since radar #21; `RADAR_REF` for a paired change).
- **Fixes:** nondeterministic silver dedupe; Iceberg 1.11+ time-travel option; lineage extractor
  resolution of the bronze ingest and the radar step; CI Airflow compose validation; shellcheck SC2015
  in `scripts/graph_mcp.sh`.
- **Docs:** README, `docs/catalog.md` (then `config/catalog.md`), `docs/object-store.md`, `docs/graph/*`, demo excerpts; the
  49 MB demo video removed from the tree (attach it to a GitHub Release).
