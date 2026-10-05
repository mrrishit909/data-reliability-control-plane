"""Tenants, a discovered warehouse, 90 days of profiles and pipeline runs, and the incidents the detector finds in that history.

    python -m dr.seed [--if-empty]
"""
import hashlib
import sys
import uuid

from psycopg.types.json import Jsonb

from core import db

from . import engine, store, world

TENANTS = {"acme": ("Acme Analytics", 13), "other": ("Second Tenant Ltd", 14)}
ROLES = ["engineer", "viewer", "admin"]


def token(tenant, role):
    """Demo credentials for local use only."""
    return f"{tenant}-{role}-demo"


def main(if_empty=False):
    db.migrate()
    with db.tx() as c:
        if if_empty and c.execute("SELECT 1 FROM tenants LIMIT 1").fetchone():
            return print("already seeded")
    out = {}
    for key, (name, seed) in TENANTS.items():
        w = world.build(seed=seed)
        t = uuid.uuid5(uuid.NAMESPACE_DNS, f"{key}.data-reliability.example")
        with db.tx() as c:
            c.execute("INSERT INTO tenants (id, name) VALUES (%s,%s)", [t, name])
            for role in ROLES:
                c.execute("INSERT INTO api_tokens VALUES (%s,%s,%s,%s,%s)", [hashlib.sha256(token(key, role).encode()).hexdigest(), t, uuid.uuid5(t, role), f"{role} ({name})", role])
        with db.tx(t) as c:
            sid = uuid.uuid5(t, "warehouse")
            c.execute("INSERT INTO data_sources (id, tenant_id, source_type, name, config_ciphertext, current_day) VALUES (%s,%s,'warehouse+dbt+airflow','analytics-warehouse',%s,%s)",
                      [sid, t, Jsonb({"ciphertext": "simulated-collector"}), w["days"] - 1])
            src = store.source(c)
            store.discover(c, src, world.manifest(w["catalog"]))
            for day in range(w["days"]):
                store.write_day(c, src, day, w["profiles"][day], [r for r in w["runs"] if r["day"] == day])
            found = 0
            for day in range(engine.MIN_HISTORY + 14, w["days"]):      # what the control plane would have raised over the quarter
                _, inc = store.scan(c, t, src, day)
                found += len(inc)
            c.execute("UPDATE incidents SET status = 'resolved'")
            c.execute("UPDATE anomalies SET status = 'resolved' WHERE asset_id IN (SELECT id FROM data_assets)")
        out[key] = {"tenant": t, "world": w, "incidents_found": found}
        print(f"{name}: {len(w['catalog'])} assets, {w['days']} days of profiles, {len(w['incidents'])} injected failures, {found} incidents raised")
    print("demo tokens:", ", ".join(token(t, r) for t in TENANTS for r in ROLES))
    return out


if __name__ == "__main__":
    main("--if-empty" in sys.argv)
