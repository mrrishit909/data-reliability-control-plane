"""Public API (modular monolith). Blueprint services map to: metadata-collector + lineage-service (discovery), profile-service,
anomaly-engine, incident-correlator, root-cause-engine, slo-service (dr/engine.py, dr/store.py), observability-api (this file).
The warehouse itself is simulated (dr/world.py).

    uvicorn dr.api:app          python -m core.jobs dr.api      # the worker
"""
import uuid

from fastapi import Depends, Header
from fastapi.encoders import jsonable_encoder
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from core import audit, db, jobs
from core.app import Ctx, Problem, create_app, run

from . import engine, store, world

READ = {"catalog:read", "jobs:read"}
PERMISSIONS = {"viewer": READ, "engineer": READ | {"discovery:run", "contracts:write", "incidents:write", "simulate"}, "admin": READ | {"discovery:run", "contracts:write", "incidents:write", "simulate", "audit:read"}}
app = create_app("data-reliability-control-plane", PERMISSIONS)
auth = app.state.auth
IdemKey = Header(None, alias="Idempotency-Key")
FRESHNESS_SLO_MIN, SLO_TARGET = 240, 0.99


def get_source(c, lock=False):
    src = store.source(c, lock)          # data_sources is under row-level security: this is the caller's warehouse or nothing
    if not src:
        raise Problem(409, "no_source", "register a source first")
    return src


def get_asset(c, src, asset_id):
    a = c.execute("SELECT id, qualified_name AS name, asset_type, owner, criticality, metadata FROM data_assets WHERE id = %s AND source_id = %s", [asset_id, src["id"]]).fetchone()
    if not a:
        raise Problem(404, "asset_not_found")
    return a


def get_incident(c, incident_id, lock=False):
    i = c.execute("SELECT * FROM incidents WHERE id = %s" + (" FOR UPDATE" if lock else ""), [incident_id]).fetchone()
    if not i:
        raise Problem(404, "incident_not_found")
    i["members"] = c.execute("""SELECT a.id, a.qualified_name AS name, a.asset_type, a.owner, a.criticality, a.metadata, n.score, n.evidence FROM incident_anomalies x JOIN anomalies n ON n.id = x.anomaly_id
                                  JOIN data_assets a ON a.id = n.asset_id WHERE x.incident_id = %s ORDER BY (a.metadata->>'layer')::int, a.qualified_name""", [incident_id]).fetchall()
    return i


# ---------------------------------------------------------------- sources + discovery

class SourceIn(BaseModel):
    name: str = Field(min_length=3, max_length=80)
    source_type: str = Field(pattern="^warehouse\\+dbt\\+airflow$", description="The one collector in this build: a simulated warehouse with a dbt-style manifest and Airflow-style DAGs")


@app.post("/v1/sources", status_code=201, tags=["catalog"], summary="Register a warehouse / orchestrator source")
def add_source(body: SourceIn, ctx: Ctx = Depends(auth("discovery:run")), idem: str | None = IdemKey):
    def work(c):
        if store.source(c):
            raise Problem(409, "source_exists", "this build monitors one warehouse per tenant")
        sid = uuid.uuid7()
        c.execute("INSERT INTO data_sources (id, tenant_id, source_type, name, config_ciphertext) VALUES (%s,%s,%s,%s,%s)", [sid, ctx.tenant_id, body.source_type, body.name, Jsonb({"ciphertext": "simulated-collector"})])
        audit.record(c, ctx, "source.registered", "data_source", sid, {"name": body.name})
        return 201, {"id": sid, "name": body.name, "source_type": body.source_type}
    return run(ctx, idem, body, work)


@app.post("/v1/discovery:run", tags=["catalog"], summary="Refresh metadata and lineage from the warehouse manifest and orchestrator (idempotent)")
def discovery(ctx: Ctx = Depends(auth("discovery:run")), idem: str | None = IdemKey):
    def work(c):
        src = get_source(c, lock=True)
        out = store.discover(c, src, world.manifest())
        audit.record(c, ctx, "discovery.completed", "data_source", src["id"], out)
        return 200, {**out, "by_type": c.execute("SELECT asset_type, count(*) AS n FROM data_assets WHERE source_id = %s GROUP BY 1 ORDER BY 2 DESC", [src["id"]]).fetchall(), "profiled_days": src["current_day"] + 1}
    return run(ctx, idem, {}, work)


@app.get("/v1/assets", tags=["catalog"], summary="Find assets by exact name")
def find_assets(name: str, ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        src = get_source(c)
        return jsonable_encoder({"items": c.execute("SELECT id, qualified_name AS name, asset_type, owner, criticality FROM data_assets WHERE source_id = %s AND qualified_name = %s", [src["id"], name]).fetchall()})


@app.get("/v1/assets/{asset_id}/lineage", tags=["catalog"], summary="Upstream and downstream lineage graph, with today's health on every node")
def lineage(asset_id: uuid.UUID, ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        src = get_source(c)
        a = get_asset(c, src, asset_id)
        cat, eds = store.assets(c, src), store.edges(c, src)
        bad = {r["name"]: r["score"] for r in c.execute("SELECT a.qualified_name AS name, n.score FROM anomalies n JOIN data_assets a ON a.id = n.asset_id WHERE a.source_id = %s AND n.day = %s AND n.status = 'open'", [src["id"], src["current_day"]])}
    up, down = engine.graph(eds)
    ups, downs = engine.reach(up, a["name"]), engine.reach(down, a["name"])
    keep = set(ups) | set(downs) | {a["name"]}
    return jsonable_encoder({"asset": a, "day": src["current_day"], "upstream": len(ups), "downstream": len(downs),
                             "nodes": [{"id": cat[n]["id"], "name": n, "type": cat[n]["asset_type"], "layer": cat[n]["metadata"]["layer"], "owner": cat[n]["owner"], "criticality": cat[n]["criticality"],
                                        "anomalous": n in bad, "focus": n == a["name"]} for n in sorted(keep, key=lambda n: (cat[n]["metadata"]["layer"], n))],
                             "edges": [{"from": s, "to": d} for s, d in eds if s in keep and d in keep]})


@app.get("/v1/assets/{asset_id}/profile", tags=["catalog"], summary="Latest statistical profile, its recent history and contract status")
def profile(asset_id: uuid.UUID, ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        src = get_source(c)
        a = get_asset(c, src, asset_id)
        rows = c.execute("SELECT day, observed_at, row_count, freshness_lag_min, null_rates, distinct_counts, distributions, schema_hash, metric_value, columns FROM profiles WHERE asset_id = %s AND day > %s ORDER BY day", [asset_id, src["current_day"] - 35]).fetchall()
        contracts = c.execute("SELECT id, contract_type, definition, severity FROM contracts WHERE asset_id = %s AND active", [asset_id]).fetchall()
    last = rows[-1]
    checks = [{"contract_id": k["id"], "type": k["contract_type"], "severity": k["severity"], **dict(zip(("passed", "message"), engine.check_contract(k["definition"], last)))} for k in contracts]
    return jsonable_encoder({"asset": a, "latest": last, "contracts": checks, "series": {"day": [r["day"] for r in rows], "row_count": [r["row_count"] for r in rows], "freshness_lag_min": [r["freshness_lag_min"] for r in rows],
                                                                                       "metric_value": [r["metric_value"] for r in rows]}})


@app.get("/v1/slo", tags=["slo"], summary="Freshness SLO attainment for critical data products over the last 30 days")
def slo(ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        src = get_source(c)
        rows = c.execute("""SELECT a.qualified_name AS name, a.criticality, count(*) AS days, round(avg((p.freshness_lag_min <= %s)::int), 4) AS attainment, round(max(p.freshness_lag_min)) AS worst_lag_min
                              FROM profiles p JOIN data_assets a ON a.id = p.asset_id WHERE a.source_id = %s AND a.criticality >= 4 AND p.day > %s GROUP BY 1, 2 ORDER BY attainment, name""",
                         [FRESHNESS_SLO_MIN, src["id"], src["current_day"] - 30]).fetchall()
    return jsonable_encoder({"objective": f"data no older than {FRESHNESS_SLO_MIN} minutes on {SLO_TARGET:.0%} of days", "window_days": 30, "meeting": sum(float(r["attainment"]) >= SLO_TARGET for r in rows), "of": len(rows), "items": rows})


# ---------------------------------------------------------------- contracts

class ContractIn(BaseModel):
    asset_id: uuid.UUID
    contract_type: str = Field(pattern="^(accepted_values|freshness|not_null|row_count_min)$")
    definition: dict
    severity: str = Field("high", pattern="^(low|medium|high)$")


@app.post("/v1/contracts", status_code=201, tags=["contracts"], summary="Create a data quality contract; it is checked against the latest profile at once")
def add_contract(body: ContractIn, ctx: Ctx = Depends(auth("contracts:write")), idem: str | None = IdemKey):
    def work(c):
        src = get_source(c)
        a = get_asset(c, src, body.asset_id)
        last = c.execute("SELECT row_count, freshness_lag_min, null_rates, distributions FROM profiles WHERE asset_id = %s ORDER BY day DESC LIMIT 1", [body.asset_id]).fetchone()
        definition = {**body.definition, "type": body.contract_type}
        try:
            passed, message = engine.check_contract(definition, last)
        except (KeyError, TypeError, ValueError) as e:
            raise Problem(422, "invalid_contract", f"definition does not fit type '{body.contract_type}': {e}") from e
        kid = uuid.uuid7()
        c.execute("UPDATE contracts SET active = false WHERE asset_id = %s AND contract_type = %s AND active", [body.asset_id, body.contract_type])      # a new contract of a type replaces the old one
        c.execute("INSERT INTO contracts (id, asset_id, contract_type, definition, severity) VALUES (%s,%s,%s,%s,%s)", [kid, body.asset_id, body.contract_type, Jsonb(definition), body.severity])
        audit.record(c, ctx, "contract.created", "contract", kid, {"asset": a["name"], "type": body.contract_type})
        return 201, {"id": kid, "asset": a["name"], "contract_type": body.contract_type, "definition": definition, "passed_now": passed, "message": message}
    return run(ctx, idem, body, work)


# ---------------------------------------------------------------- simulator (stands in for the warehouse moving forward a day)

class Failure(BaseModel):
    kind: str = Field(pattern="^(" + "|".join(world.FAILURES) + ")$")
    asset: str


class AdvanceIn(BaseModel):
    failures: list[Failure] = Field(default_factory=list, max_length=5)


@app.post("/v1/simulator:advance", tags=["simulator"], summary="Run the simulated warehouse for one more day, optionally with a failure injected, and scan it")
def advance(body: AdvanceIn, ctx: Ctx = Depends(auth("simulate")), idem: str | None = IdemKey):
    def work(c):
        src = get_source(c, lock=True)
        cat = world.catalog()
        for f in body.failures:
            if f.asset not in cat:
                raise Problem(404, "asset_not_found", f"no asset named '{f.asset}'")
        day = src["current_day"] + 1
        profiles = world.profiles_for_day(cat, day, [(f.kind, f.asset) for f in body.failures])
        dags = sorted({a["dag"] for a in cat.values()})
        stale = {cat[f.asset]["dag"] for f in body.failures if f.kind == "stale_source"}
        store.write_day(c, src, day, profiles, [{"dag": d, "day": day, "status": "failed" if d in stale else "success", "code_version": "v1", "deployed": False} for d in dags])
        c.execute("UPDATE data_sources SET current_day = %s WHERE id = %s", [day, src["id"]])
        signals, incidents = store.scan(c, ctx.tenant_id, src, day)
        audit.record(c, ctx, "warehouse.day_processed", "data_source", src["id"], {"day": day, "injected": [f.model_dump() for f in body.failures], "anomalies": len(signals), "incidents": len(incidents), "detector": engine.VERSION})
        return 200, {"day": day, "observed_at": store.when(day), "injected": [f.model_dump() for f in body.failures], "pipeline_runs": {"total": len(dags), "succeeded": len(dags) - len(stale), "failed": len(stale)},
                     "profiles_written": len(profiles), "anomalies": len(signals), "incidents": incidents}
    return run(ctx, idem, body, work)


# ---------------------------------------------------------------- anomalies + incidents

@app.get("/v1/anomalies", tags=["incidents"], summary="Anomaly feed, filtered by status and day")
def anomalies(status: str = "open", day: int | None = None, limit: int = 50, ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        src = get_source(c)
        rows = c.execute("""SELECT n.id, a.qualified_name AS asset, a.asset_type, a.criticality, (a.metadata->>'layer')::int AS layer, n.anomaly_type, n.score, n.day, n.opened_at, n.status, n.evidence
                              FROM anomalies n JOIN data_assets a ON a.id = n.asset_id WHERE a.source_id = %s AND n.status = %s AND (%s::int IS NULL OR n.day = %s)
                             ORDER BY n.day DESC, layer, a.qualified_name LIMIT %s""", [src["id"], status, day, day, max(1, min(limit, 200))]).fetchall()
        runs = c.execute("SELECT status, count(*) AS n FROM pipeline_runs WHERE source_id = %s AND day = %s GROUP BY 1", [src["id"], day if day is not None else src["current_day"]]).fetchall()
    return jsonable_encoder({"count": len(rows), "detector": engine.VERSION, "pipeline_runs_that_day": {r["status"]: r["n"] for r in runs}, "items": rows})


@app.get("/v1/incidents", tags=["incidents"], summary="Incidents: related anomalies grouped through lineage")
def incidents(status: str = "open", ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        rows = c.execute("""SELECT i.id, i.title, i.severity, i.status, i.day, i.opened_at, count(x.anomaly_id) AS anomalies, r.qualified_name AS root_cause
                              FROM incidents i LEFT JOIN incident_anomalies x ON x.incident_id = i.id LEFT JOIN data_assets r ON r.id = i.root_cause_asset_id
                             WHERE i.status = %s GROUP BY i.id, r.qualified_name ORDER BY i.day DESC, anomalies DESC LIMIT 50""", [status]).fetchall()
        total = c.execute("SELECT count(*) AS n FROM anomalies n JOIN incident_anomalies x ON x.anomaly_id = n.id JOIN incidents i ON i.id = x.incident_id WHERE i.status = %s", [status]).fetchone()["n"]
    return jsonable_encoder({"incidents": len(rows), "anomalies_grouped": total, "items": rows})


@app.get("/v1/incidents/{incident_id}/blast-radius", tags=["incidents"], summary="Everything downstream of the incident: tables, dashboards and models, with owners")
def blast_radius(incident_id: uuid.UUID, ctx: Ctx = Depends(auth("catalog:read"))):
    with db.tx(ctx.tenant_id) as c:
        i = get_incident(c, incident_id)
        src = get_source(c)
        cat, eds = store.assets(c, src), store.edges(c, src)
    up, down = engine.graph(eds)
    members = {m["name"] for m in i["members"]}
    origins = [m for m in members if not (set(up.get(m, ())) & members)]
    reached = {}
    for o in origins:
        for n, d in engine.reach(down, o).items():
            reached[n] = min(d, reached.get(n, 99))
    for o in origins:
        reached.setdefault(o, 0)
    items = [{"name": n, "type": cat[n]["asset_type"], "owner": cat[n]["owner"], "criticality": cat[n]["criticality"], "layer": cat[n]["metadata"]["layer"], "hops_from_origin": d,
              "status": "anomalous" if n in members else "downstream, no anomaly yet"} for n, d in sorted(reached.items(), key=lambda kv: (cat[kv[0]]["metadata"]["layer"], kv[0]))]
    by_type = {}
    for x in items:
        by_type[x["type"]] = by_type.get(x["type"], 0) + 1
    return jsonable_encoder({"incident_id": incident_id, "title": i["title"], "origins": sorted(origins), "assets_in_blast_radius": len(items), "already_anomalous": sum(x["status"] == "anomalous" for x in items),
                             "by_type": by_type, "owners_to_notify": sorted({x["owner"] for x in items}), "critical": [x["name"] for x in items if x["criticality"] >= 5], "items": items,
                             "edges": [{"from": s, "to": d} for s, d in eds if s in reached and d in reached]})


@app.post("/v1/incidents/{incident_id}:diagnose", tags=["incidents"], summary="Rank candidate root causes with the evidence for each")
def diagnose(incident_id: uuid.UUID, ctx: Ctx = Depends(auth("incidents:write")), idem: str | None = IdemKey):
    def work(c):
        i = get_incident(c, incident_id, lock=True)
        src = get_source(c)
        cat, eds = store.assets(c, src), store.edges(c, src)
        signals = {m["name"]: m["evidence"]["signals"] for m in i["members"]}
        changes = {}
        for r in c.execute("SELECT job_name, status, code_version, metadata FROM pipeline_runs WHERE source_id = %s AND day = %s", [src["id"], i["day"]]):
            note = "pipeline run failed" if r["status"] == "failed" else f"new code deployed ({r['code_version']})" if r["metadata"].get("deployed") else None
            if note:
                for n, a in cat.items():
                    if a["metadata"]["dag"] == r["job_name"]:
                        changes.setdefault(n, []).append(f"{r['job_name']}: {note}")
        for n, sig in signals.items():
            changes.setdefault(n, [])
            changes[n] += [s["detail"] for s in sig if s["metric"] == "schema"]
        ranked = engine.rank_root_causes(signals, eds, signals, {k: v for k, v in changes.items() if v})
        root = ranked[0]
        diag = {"engine": engine.VERSION, "root_cause": root, "runner_up": ranked[1] if len(ranked) > 1 else None, "baseline_loudest_alert": engine.baseline_root(list(signals), signals)}
        c.execute("UPDATE incidents SET root_cause_asset_id = %s, diagnosis = %s WHERE id = %s", [cat[root["asset"]]["id"], Jsonb(diag), incident_id])
        audit.record(c, ctx, "incident.diagnosed", "incident", incident_id, {"root_cause": root["asset"], "score": root["score"], "engine": engine.VERSION})
        runs = c.execute("SELECT status, count(*) AS n FROM pipeline_runs WHERE source_id = %s AND day = %s GROUP BY 1", [src["id"], i["day"]]).fetchall()
        return 200, {"incident_id": incident_id, "root_cause": {**root, "owner": cat[root["asset"]]["owner"], "type": cat[root["asset"]]["asset_type"]}, "candidates": ranked[:5],
                     "baseline_loudest_alert": diag["baseline_loudest_alert"], "pipeline_runs_that_day": {r["status"]: r["n"] for r in runs}, "engine": engine.VERSION,
                     "summary": f"{root['asset']} (owner {cat[root['asset']]['owner']}) is the most likely origin: {root['why']}."}
    return run(ctx, idem, {}, work)


@app.post("/v1/incidents/{incident_id}:resolve", tags=["incidents"], summary="Close an incident, only if today's data is clean and every contract on its assets passes")
def resolve(incident_id: uuid.UUID, ctx: Ctx = Depends(auth("incidents:write")), idem: str | None = IdemKey):
    def work(c):
        i = get_incident(c, incident_id, lock=True)
        src = get_source(c)
        ids = [m["id"] for m in i["members"]]
        still = c.execute("SELECT a.qualified_name AS name FROM anomalies n JOIN data_assets a ON a.id = n.asset_id WHERE n.asset_id = ANY(%s) AND n.day = %s AND n.day > %s", [ids, src["current_day"], i["day"]]).fetchall()
        checks = []
        for k in c.execute("""SELECT k.id, k.contract_type, k.definition, a.qualified_name AS asset, a.id AS asset_id FROM contracts k JOIN data_assets a ON a.id = k.asset_id
                               WHERE k.active AND (k.asset_id = ANY(%s) OR k.asset_id = %s)""", [ids, i["root_cause_asset_id"]]).fetchall():
            last = c.execute("SELECT row_count, freshness_lag_min, null_rates, distributions FROM profiles WHERE asset_id = %s ORDER BY day DESC LIMIT 1", [k["asset_id"]]).fetchone()
            ok, msg = engine.check_contract(k["definition"], last)
            checks.append({"asset": k["asset"], "contract_type": k["contract_type"], "passed": ok, "message": msg})
        if src["current_day"] <= i["day"] or still or not all(x["passed"] for x in checks):
            raise Problem(409, "not_recovered", "no clean day of data has been observed since the incident" if src["current_day"] <= i["day"] else
                          f"still anomalous: {[s['name'] for s in still]}; failing contracts: {[x['asset'] for x in checks if not x['passed']]}")
        c.execute("UPDATE incidents SET status = 'resolved' WHERE id = %s", [incident_id])
        c.execute("UPDATE anomalies SET status = 'resolved' WHERE id IN (SELECT anomaly_id FROM incident_anomalies WHERE incident_id = %s)", [incident_id])
        audit.record(c, ctx, "incident.resolved", "incident", incident_id, {"verified_on_day": src["current_day"], "contracts_checked": len(checks)})
        return 200, {"incident_id": incident_id, "status": "resolved", "verified_on_day": src["current_day"], "assets_rechecked": len(ids), "anomalies_today_on_those_assets": 0, "contracts": checks}
    return run(ctx, idem, {}, work)
