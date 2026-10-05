# AI Data Reliability & Observability Control Plane

Watches a data warehouse the way an SRE tool watches services: discovers tables, dashboards and their lineage, profiles every
table daily, detects anomalies that no failed job would reveal, groups related anomalies into one incident, shows what is
downstream, ranks the likely root cause with evidence, and refuses to close the incident until the data checks out.

Built from blueprint 8 of an "Enterprise SaaS + AI" build book as a **vertical slice**: the demo scenario end to end, with the
platform parts real and the rest listed under [Not built](#not-built-and-why).

**The warehouse, its tables and the failures are simulated. Real warehouses have messier lineage and noisier metrics than this one.**

## Run it

```bash
docker compose up --build        # migrates, seeds two tenants with 90 days of history, serves http://localhost:8108/ui/
docker compose run --rm test     # 34 tests against a throwaway database
```

Open http://localhost:8108/ui/ and press **Run all steps**, or `make bootstrap demo`. API docs at `/docs`.
Demo tokens (local only): `acme-engineer-demo`, `acme-viewer-demo`, `acme-admin-demo`.

## The demo, step by step

1. Discovery reads a dbt-style manifest and Airflow-style DAGs: 72 assets, 82 lineage edges, 318 columns, 9 DAGs. The executive revenue dashboard depends on 28 upstream assets; all healthy.
2. Overnight the CRM export stops sending opportunities in the `won` stage. All 9 pipeline runs report success and row counts look normal.
3. The detector flags 10 assets: the distribution of `stage` shifted (PSI 0.96, `won` stopped arriving) and the business metric per row fell while volume did not.
4. The 10 anomalies are connected through lineage, so they arrive as one sev1 incident, not ten alerts.
5. Blast radius: 5 tables, 1 view, 3 dashboards and 1 model across 4 owning teams, including the critical executive dashboard.
6. Root cause: `raw.crm_opportunities` ranks first (the whole incident is downstream of it and its own inputs are healthy). The loudest alert was on a dashboard four layers downstream.
7. Resolving before the fix is refused (409). After a clean day arrives, an accepted-values contract is added at the source, verified, and the incident closes.

## Architecture

```mermaid
flowchart LR
  UI[Web UI] --> API
  SIM[Simulated warehouse<br/>dbt-style manifest, DAG runs, daily profiles] --> API
  subgraph API[FastAPI monolith]
    MC[metadata-collector<br/>+ lineage-service]
    PS[profile-service]
    AE[anomaly-engine]
    IC[incident-correlator]
    RC[root-cause-engine]
    SL[slo-service + contracts]
  end
  API -->|tenant tx, RLS| PG[(PostgreSQL 16)]
```

| Piece | How it works |
|---|---|
| Lineage | Assets and edges are upserted from the manifest (idempotent). Upstream / downstream reach is a breadth-first search. Table-level only. |
| Anomaly detection | Per asset, against its own last 28 days: robust z-score of row count against the same weekday (median and MAD, with the median week-over-week growth removed), robust z of the business metric per row, freshness over 6 hours, schema hash change, null-rate jump, and population stability index over 0.25 for categorical columns. An asset alerts on one strong signal or two independent moderate ones. |
| Incident correlation | Union-find over the day's anomalous assets: any two connected through lineage are one incident. |
| Root cause | Each anomalous asset and its direct parents is scored: 45% share of the incident downstream of it, 30% its own inputs being healthy, 15% strength of its own anomaly, 10% a failed run, deploy or schema change that day. Output carries the evidence in words. |
| Contracts | accepted_values, freshness, not_null, row_count_min, checked against the latest profile. |
| Resolution | Refused unless a later day exists with no anomalies on the incident's assets and every contract on them passing. |
| Platform | Row-level security per tenant, idempotency keys, hash-chained audit log, `/metrics`, RFC 7807 errors. |

## Data model

`migrations/002_reliability.sql` follows the blueprint (data_sources, data_assets, asset_columns, lineage_edges, profiles,
contracts, anomalies, incidents, incident_anomalies, pipeline_runs); additions are marked `(+)`.

## API

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/sources` | Register a warehouse / orchestrator source |
| POST | `/v1/discovery:run` | Refresh metadata and lineage |
| GET | `/v1/assets/{id}/lineage` | Upstream / downstream graph with today's health |
| GET | `/v1/assets/{id}/profile` | Latest profile, history and contract status |
| POST | `/v1/contracts` | Create a quality contract |
| GET | `/v1/anomalies` | Anomaly feed |
| GET | `/v1/incidents/{id}/blast-radius` | Affected downstream assets and owners |
| POST | `/v1/incidents/{id}:diagnose` | Ranked root causes with evidence |
| GET | `/v1/incidents` · `/v1/slo` · `/v1/assets?name=` | (+) Incident list · freshness SLO attainment · lookup |
| POST | `/v1/incidents/{id}:resolve` | (+) Close, only if recovery is verified |
| POST | `/v1/simulator:advance` | (+) Run the simulated warehouse one more day, optionally with a failure |

Contract: [`docs/openapi.json`](docs/openapi.json).

## Measured

[`docs/evaluation.md`](docs/evaluation.md) (`python -m dr.evaluate`: 12 simulated quarters, 108 injected failures of six kinds) and [`docs/performance.md`](docs/performance.md).

| Component | Result | Baseline |
|---|---|---|
| Anomaly detection, per asset-day | precision 97.6%, recall 77.7% | three-sigma on row count: precision 100%, recall 5.9% |
| Failures caught on their first day | 105 of 108 | |
| Alert grouping | 1,339 anomalous asset-days became 202 incidents (6.6 alerts per incident); each detected failure arrived as a single incident | |
| Root cause ranked first / in top three | 99 of 105 (94%) / 105 of 105 | loudest alert: 33 of 105 (31%) |

Truth is exact because the warehouse is simulated: an asset-day counts as affected when its profile differs by more than 3% from
the same day without the failure. Recall is 78%, not higher, mostly because small effects far downstream stay under the
alert threshold; the three failures missed on day one were of that kind. The noise in this simulator is tidy (one weekly cycle,
mild growth), so the precision figure would not survive a real warehouse unchanged.

## The hardest tradeoff

Sensitivity against alert fatigue. The first detector alerted on any metric three robust deviations from normal and produced a
stream of false alarms: in the week after each real incident (the incident itself had bent the trend estimate), on tiny dashboard
tables, and on single-metric wobbles. Each fix gave up some recall: the trend is now the median week-over-week growth so one bad
week cannot move it, and a lone moderate signal is not an alert at all; it takes one strong signal or two independent ones. That
costs the small downstream effects (recall 78%) and buys a feed where nearly every alert is real (precision 98%) and one failure is
one incident. For an on-call tool that is the right side to err on: a missed faint symptom is usually still covered by the same
incident's louder members, while a noisy feed gets muted and then misses everything.

## Threat model (summary)

| Threat | Mitigation here | Gap |
|---|---|---|
| One tenant seeing another's catalog or incidents | Row-level security on data_sources and incidents; every asset, profile, anomaly and contract query is scoped through the caller's source; tested with a second tenant | Asset-level tables rely on that join, not their own policy |
| Leaking warehouse data | Only metadata and aggregate statistics are stored, never rows | Distribution profiles can still reveal category names |
| Warehouse credentials | Column is named `config_ciphertext` and holds a placeholder; no real connector exists | No KMS, no rotation |
| Closing an incident that is not fixed | Resolve re-checks anomalies and contracts and returns 409 otherwise; diagnose and resolve are audited in a hash chain | No external anchor for the chain |
| A viewer changing state | Deny-by-default permissions per role; tested as a matrix | No SSO |

## Not built, and why

- **Real collectors** (Snowflake / BigQuery information schema, dbt artifacts, Airflow API): a deterministic simulator provides the manifest, runs and profiles.
- **Column-level lineage and SQL parsing**: lineage is table-level, taken from declared dependencies.
- **Profiling real tables**: profiles are generated, so sampling cost and query pushdown are not exercised.
- **Learned models** (forecasting, isolation forests): robust statistics were enough for the injected failure library and are explainable in one sentence each.
- **Alert routing** (Slack, PagerDuty), on-call schedules, incident timelines and postmortems: owners are listed, nobody is paged.
- **Error budgets and burn-rate alerts**: SLO attainment over 30 days is reported, nothing more.
- **Kafka, Redis, OpenTelemetry, Grafana, Terraform, CI, SSO, a Next.js front end**: not needed to prove the slice; no cloud account used.

## Commercial sketch

Buyer: heads of data platform and analytics engineering. Pricing shape from the blueprint: usage-based by monitored
tables and pipeline runs, SSO and RBAC for enterprise, incident automation as a premium tier. The UI's "What is it worth?" panel multiplies assumed incident counts
and triage hours; every input there is an assumption.

## Layout

```
core/        platform kit: db + RLS, jobs, audit chain, HTTP, scenario runner, load test
dr/          world (simulated warehouse + failure library), engine (detector, correlator, root cause, contracts), store, api, seed, evaluate
migrations/  forward-only SQL          web/   UI, scenario.json, demo.json (recorded run)
tests/       34 tests                  docs/  evaluation.md, performance.md, openapi.json
```
