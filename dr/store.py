"""Persistence for the control plane: discovery upserts, profile and run writes, the day's scan, and reads the API shares."""
import datetime
import uuid

from psycopg.types.json import Jsonb

from core import db

from . import engine, world

EPOCH = datetime.datetime(2026, 7, 1, 6, tzinfo=datetime.UTC)      # day 0 of the simulated warehouse


def when(day):
    return EPOCH + datetime.timedelta(days=day)


def source(c, lock=False):
    return c.execute("SELECT * FROM data_sources ORDER BY name LIMIT 1" + (" FOR UPDATE" if lock else "")).fetchone()


def discover(c, src, manifest):
    """metadata-collector + lineage-service: upsert assets, columns and edges from a manifest. Idempotent."""
    assets, edges = world.parse_manifest(manifest)
    for a in assets:
        aid = uuid.uuid5(src["id"], a["name"])
        c.execute("""INSERT INTO data_assets (id, source_id, asset_type, qualified_name, owner, criticality, metadata) VALUES (%s,%s,%s,%s,%s,%s,%s)
                     ON CONFLICT (source_id, qualified_name) DO UPDATE SET asset_type = excluded.asset_type, owner = excluded.owner, criticality = excluded.criticality, metadata = excluded.metadata""",
                  [aid, src["id"], a["type"], a["name"], a["owner"], a["criticality"], Jsonb({"layer": a["layer"], "dag": a["dag"]})])
        db.many(c, "INSERT INTO asset_columns (id, asset_id, name, data_type, nullable, tags) VALUES (%s,%s,%s,'text',true,'{}') ON CONFLICT (asset_id, name) DO NOTHING", [(uuid.uuid7(), aid, col) for col in a["columns"]])
    before = c.execute("SELECT count(*) AS n FROM lineage_edges e JOIN data_assets a ON a.id = e.src_asset_id WHERE a.source_id = %s", [src["id"]]).fetchone()["n"]
    db.many(c, "INSERT INTO lineage_edges (src_asset_id, dst_asset_id, edge_type, discovered_at, metadata) VALUES (%s,%s,'table',now(),'{}') ON CONFLICT (src_asset_id, dst_asset_id) DO NOTHING",
            [(uuid.uuid5(src["id"], p), uuid.uuid5(src["id"], ch)) for p, ch in edges])
    return {"assets": len(assets), "lineage_edges": len(edges), "new_edges": len(edges) - before if before <= len(edges) else 0, "dags": len(manifest["dags"]), "columns": sum(len(a["columns"]) for a in assets)}


def write_day(c, src, day, profiles, runs):
    db.many(c, """INSERT INTO profiles (id, asset_id, observed_at, row_count, null_rates, distinct_counts, distributions, schema_hash, day, freshness_lag_min, metric_value, columns)
                  VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (asset_id, day) DO NOTHING""",
            [(uuid.uuid7(), uuid.uuid5(src["id"], n), when(day), p["row_count"], Jsonb(p["null_rates"]), Jsonb(p["distinct_counts"]), Jsonb(p["distributions"]), p["schema_hash"], day, p["freshness_lag_min"],
              p["metric_value"], Jsonb(p["columns"])) for n, p in profiles.items()])
    db.many(c, "INSERT INTO pipeline_runs (id, source_id, job_name, started_at, ended_at, status, code_version, metadata, day) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [(uuid.uuid7(), src["id"], r["dag"], when(day), when(day) + datetime.timedelta(minutes=20), r["status"], r["code_version"], Jsonb({"deployed": r["deployed"]}), day) for r in runs])


def assets(c, src):
    rows = c.execute("SELECT id, qualified_name AS name, asset_type, owner, criticality, metadata FROM data_assets WHERE source_id = %s", [src["id"]]).fetchall()
    return {r["name"]: r for r in rows}


def edges(c, src):
    return [(r["s"], r["d"]) for r in c.execute("""SELECT a.qualified_name AS s, b.qualified_name AS d FROM lineage_edges e JOIN data_assets a ON a.id = e.src_asset_id JOIN data_assets b ON b.id = e.dst_asset_id
                                                    WHERE a.source_id = %s""", [src["id"]])]


def history(c, src, upto, window=36):
    """{asset name: [(day, profile)]} for the days before `upto` plus `upto` itself, oldest first."""
    out = {}
    for r in c.execute("""SELECT a.qualified_name AS name, p.day, p.row_count, p.freshness_lag_min AS freshness_lag_min, p.null_rates, p.distinct_counts, p.distributions, p.schema_hash, p.metric_value, p.columns
                            FROM profiles p JOIN data_assets a ON a.id = p.asset_id WHERE a.source_id = %s AND p.day BETWEEN %s AND %s ORDER BY p.day""", [src["id"], upto - window, upto]):
        out.setdefault(r["name"], []).append((r["day"], r))
    return out


def scan(c, tenant_id, src, day):
    """anomaly-engine + incident-correlator for one day. Replaces that day's anomalies and open incidents."""
    hist, cat, eds = history(c, src, day), assets(c, src), edges(c, src)
    signals = {}
    for name, series in hist.items():
        if series and series[-1][0] == day:
            sig = engine.detect(series[:-1], series[-1][1], day)
            if engine.verdict(sig):
                signals[name] = sig
    c.execute("DELETE FROM incidents WHERE day = %s", [day])
    c.execute("DELETE FROM anomalies WHERE day = %s AND asset_id IN (SELECT id FROM data_assets WHERE source_id = %s)", [day, src["id"]])
    ids = {}
    for name, sig in signals.items():
        ids[name] = uuid.uuid7()
        top = max(sig, key=lambda s: s["score"])
        c.execute("INSERT INTO anomalies (id, asset_id, anomaly_type, opened_at, score, evidence, status, day) VALUES (%s,%s,%s,%s,%s,%s,'open',%s)",
                  [ids[name], cat[name]["id"], top["metric"].split(":")[0], when(day), top["score"], Jsonb({"signals": sig, "detector": engine.VERSION}), day])
    incidents = []
    for group in engine.correlate(signals, eds):
        worst = max(group, key=lambda n: cat[n]["criticality"])
        iid = uuid.uuid7()
        sev = "sev1" if cat[worst]["criticality"] >= 5 else "sev2" if cat[worst]["criticality"] >= 4 else "sev3"
        title = f"{len(group)} related data anomalies reaching {worst}" if len(group) > 1 else f"Anomaly on {worst}"
        c.execute("INSERT INTO incidents (id, tenant_id, opened_at, severity, title, status, day) VALUES (%s,%s,%s,%s,%s,'open',%s)", [iid, tenant_id, when(day), sev, title, day])
        db.many(c, "INSERT INTO incident_anomalies VALUES (%s,%s)", [(iid, ids[n]) for n in group])
        incidents.append({"id": iid, "title": title, "severity": sev, "assets": sorted(group)})
    return signals, incidents
