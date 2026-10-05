"""Synthetic data platform: a warehouse's assets and lineage (in the shape of a dbt manifest and Airflow DAGs),
90 days of daily statistical profiles, and a library of six silent failures injected at known places.

Nothing here touches a real warehouse: profiles are generated, with each table's numbers derived from its parents' so a
fault at a source shows up downstream the way it would in a real pipeline. `build()` is pure and deterministic.
"""
import functools
import hashlib
import random

SOURCES = {"crm": ["accounts", "contacts", "opportunities", "leads", "activities"], "billing": ["invoices", "payments", "subscriptions", "refunds", "plans"],
           "product": ["events", "sessions", "users", "features", "errors"], "marketing": ["campaigns", "spend", "clicks", "emails", "webforms"], "support": ["tickets", "csat"]}
INTERMEDIATE = {"int_customer_360": ["crm_accounts", "crm_contacts", "billing_subscriptions", "product_users"], "int_pipeline": ["crm_opportunities", "crm_leads", "crm_activities"],
                "int_revenue": ["billing_invoices", "billing_payments", "billing_refunds", "billing_subscriptions", "billing_plans"], "int_usage": ["product_events", "product_sessions", "product_features"],
                "int_marketing_touch": ["marketing_campaigns", "marketing_clicks", "marketing_emails", "marketing_webforms", "marketing_spend"], "int_support": ["support_tickets", "support_csat", "product_users"],
                "int_reliability": ["product_errors", "product_sessions"]}
MARTS = {"mart_revenue_daily": ["int_revenue", "int_customer_360"], "mart_pipeline": ["int_pipeline", "int_customer_360"], "mart_bookings_forecast": ["mart_pipeline", "int_revenue"],
         "mart_retention": ["int_usage", "int_revenue", "int_customer_360"], "mart_marketing_roi": ["int_marketing_touch", "mart_pipeline", "int_revenue"], "mart_support_health": ["int_support"],
         "mart_product_adoption": ["int_usage", "int_customer_360"], "mart_finance_close": ["int_revenue"], "mart_customer_health": ["int_usage", "int_support", "int_customer_360"],
         "mart_reliability": ["int_reliability"]}
CONSUMERS = {"dash.executive_revenue": ["mart_revenue_daily", "mart_pipeline", "mart_bookings_forecast"], "dash.sales_pipeline": ["mart_pipeline"], "dash.marketing_roi": ["mart_marketing_roi"],
             "dash.customer_health": ["mart_customer_health"], "dash.finance_close": ["mart_finance_close"], "dash.product_adoption": ["mart_product_adoption"], "dash.support": ["mart_support_health"],
             "dash.retention": ["mart_retention"], "dash.reliability": ["mart_reliability"], "ml.churn_model": ["mart_retention", "mart_customer_health"], "ml.lead_scoring": ["mart_pipeline", "mart_marketing_roi"]}
# a categorical column per source table that travels down the lineage with it
CATEGORICAL = {"crm_opportunities": ("stage", {"prospect": 0.34, "qualified": 0.26, "proposal": 0.17, "won": 0.13, "lost": 0.10}), "billing_invoices": ("status", {"paid": 0.82, "open": 0.12, "void": 0.06}),
               "product_events": ("platform", {"web": 0.55, "ios": 0.25, "android": 0.20}), "marketing_clicks": ("channel", {"search": 0.4, "social": 0.3, "email": 0.2, "display": 0.1}),
               "support_tickets": ("priority", {"low": 0.5, "normal": 0.35, "urgent": 0.15}), "crm_leads": ("source", {"inbound": 0.5, "outbound": 0.3, "partner": 0.2})}
FAILURES = ["stale_source", "schema_rename", "duplicated_ingestion", "broken_join", "category_disappearance", "timezone_shift"]
OWNERS = {"crm": "sales-ops", "billing": "finance-data", "product": "product-analytics", "marketing": "growth-data", "support": "cx-analytics"}
HISTORY = 90


@functools.lru_cache(maxsize=1)
def catalog():
    """-> {name: {layer, type, parents, owner, criticality, columns, dag, base_rows}} in dependency order."""
    cat = {}
    for src, tables in SOURCES.items():
        for t in tables:
            raw, stg = f"raw.{src}_{t}", f"stg_{src}_{t}"
            cols = ["id", "updated_at", "account_id"] + ([CATEGORICAL[f"{src}_{t}"][0]] if f"{src}_{t}" in CATEGORICAL else []) + ["amount" if src == "billing" else "value"]
            cat[raw] = {"layer": 0, "type": "table", "parents": [], "owner": OWNERS[src], "criticality": 2, "columns": cols, "dag": f"ingest_{src}", "source": src}
            cat[stg] = {"layer": 1, "type": "view", "parents": [raw], "owner": OWNERS[src], "criticality": 2, "columns": cols, "dag": "dbt_staging", "source": src}
    for name, deps in INTERMEDIATE.items():
        cat[name] = {"layer": 2, "type": "table", "parents": [f"stg_{d}" for d in deps], "owner": "analytics-engineering", "criticality": 3, "dag": "dbt_core"}
    for name, deps in MARTS.items():
        cat[name] = {"layer": 3, "type": "table", "parents": deps, "owner": "analytics-engineering", "criticality": 4, "dag": "dbt_marts"}
    for name, deps in CONSUMERS.items():
        cat[name] = {"layer": 4, "type": "dashboard" if name.startswith("dash.") else "ml_model", "parents": deps, "owner": "bi-team" if name.startswith("dash.") else "ml-platform",
                     "criticality": 5 if name in ("dash.executive_revenue", "dash.finance_close", "ml.churn_model") else 3, "dag": "bi_refresh"}
    rng = random.Random(1)
    for name, a in cat.items():
        a["base_rows"] = rng.choice([8_000, 20_000, 60_000, 150_000]) if a["layer"] == 0 else None
        if a["layer"] >= 2:      # a table carries every categorical column that reaches it through its parents
            a["columns"] = ["id", "day"] + sorted({c for p in a["parents"] for c in cat[p]["columns"] if c in {v[0] for v in CATEGORICAL.values()}}) + ["metric"]
    return cat


def descendants(cat, root):
    out, frontier = set(), [root]
    while frontier:
        x = frontier.pop()
        for name, a in cat.items():
            if x in a["parents"] and name not in out:
                out.add(name)
                frontier.append(name)
    return out


def _noise(name, day, salt, scale):
    h = int(hashlib.sha256(f"{name}|{day}|{salt}".encode()).hexdigest()[:8], 16) / 0xFFFFFFFF      # deterministic per asset and day
    return 1 + (h - 0.5) * 2 * scale


def schema_hash(columns):
    return hashlib.sha256("|".join(columns).encode()).hexdigest()[:12]


def profiles_for_day(cat, day, failures=()):
    """Profiles of every asset for one day. failures: [(kind, root asset)] active that day.
    Each asset's numbers come from its parents', so a fault at the root appears downstream with the right shape."""
    weekday = day % 7
    season = [1.0, 1.04, 1.05, 1.03, 0.98, 0.55, 0.5][weekday] * (1 + 0.002 * day)
    out = {}
    cat_of = {v[0]: k for k, v in CATEGORICAL.items()}
    for name, a in cat.items():
        mine = [k for k, root in failures if root == name]
        parents = [out[p] for p in a["parents"]]
        if a["layer"] == 0:
            rows, lag = a["base_rows"] * season * _noise(name, day, "rows", 0.04), 35 * _noise(name, day, "lag", 0.5)
            dist = {}
            key = name.split(".", 1)[1]
            if key in CATEGORICAL:
                col, shares = CATEGORICAL[key]
                d = {v: s * _noise(name, day, v, 0.06) for v, s in shares.items()}
                dist[col] = {v: s / sum(d.values()) for v, s in d.items()}
            p = {"rows": rows, "lag": lag, "dist": dist, "columns": list(a["columns"]), "nulls": {c: 0.01 * _noise(name, day, c, 0.5) for c in a["columns"][1:]}, "mult": 1.0}
        else:
            w = 1 / len(parents)
            mult = 1 + sum(w * (q["mult"] - 1) for q in parents)                 # a doubled or halved parent moves the child in proportion to its weight
            base = sum(cat_rows(cat, q_name, day) for q_name in a["parents"]) * (0.98 if a["layer"] == 1 else 0.35 if a["layer"] == 2 else 0.5 if a["layer"] == 3 else 0.02)
            dist = {}
            for q in parents:
                dist.update(q["dist"])
            dist = {c: v for c, v in dist.items() if c in a["columns"]}
            nulls = {c: max([q["nulls"].get(c, 0.0) for q in parents] or [0.0]) for c in a["columns"][1:] if c != "metric"}
            p = {"rows": base * mult * _noise(name, day, "rows", 0.015), "lag": max(q["lag"] for q in parents) + 12 * _noise(name, day, "lag", 0.4), "dist": dist, "columns": list(a["columns"]), "nulls": nulls, "mult": mult}
        for kind in mine:
            if kind == "stale_source":
                p["lag"] += 26 * 60
                p["rows"] *= 0.03
                p["mult"] *= 0.03
            elif kind == "duplicated_ingestion":
                p["rows"] *= 2
                p["mult"] *= 2
            elif kind == "broken_join":
                p["rows"] *= 0.55
                p["mult"] *= 0.55
                p["nulls"] = {c: min(1.0, v + 0.4) for c, v in p["nulls"].items()}
            elif kind == "timezone_shift":
                p["rows"] *= 1.22 if day % 2 else 0.8
                p["mult"] *= 1.22 if day % 2 else 0.8
            elif kind == "schema_rename":                                        # a column is renamed upstream: downstream it arrives empty
                col = next(iter(p["dist"]), p["columns"][-1])                    # the categorical column if the table has one
                p["columns"] = [c + "_v2" if c == col else c for c in p["columns"]]
                p["nulls"][col] = 1.0
            elif kind == "category_disappearance" and p["dist"]:                 # one value stops arriving; row counts stay normal
                col = next(iter(p["dist"]))
                gone = "won" if "won" in p["dist"][col] else list(p["dist"][col])[0]
                rest = {v: s for v, s in p["dist"][col].items() if v != gone}
                p["dist"][col] = {**{v: s / sum(rest.values()) for v, s in rest.items()}, gone: 0.0}
        # a business number computed from the table: for anything fed by opportunities it is driven by the share of 'won'
        won = p["dist"].get("stage", {}).get("won")
        empty = max(p["nulls"].values()) if p["nulls"] else 0.0
        p["metric"] = p["rows"] * (won / 0.13 if won is not None else 1.0) * (1 - 0.8 * max(0.0, empty - 0.05)) * 12.5
        out[name] = p
    return {name: {"row_count": int(p["rows"]), "freshness_lag_min": round(p["lag"], 1), "null_rates": {k: round(v, 4) for k, v in p["nulls"].items()}, "distributions": {c: {k: round(v, 4) for k, v in d.items()} for c, d in p["dist"].items()},
                   "distinct_counts": {c: sum(v > 0 for v in d.values()) for c, d in p["dist"].items()}, "metric_value": round(p["metric"], 1), "schema_hash": schema_hash(p["columns"]), "columns": p["columns"]}
            for name, p in out.items()}


@functools.lru_cache(maxsize=None)
def _rows(name, day):
    return cat_rows(catalog(), name, day, _memo=True)


def cat_rows(cat, name, day, _memo=False):
    """Undisturbed row count of an asset for a day (parents first)."""
    if not _memo:
        return _rows(name, day)
    a = cat[name]
    season = [1.0, 1.04, 1.05, 1.03, 0.98, 0.55, 0.5][day % 7] * (1 + 0.002 * day)
    if a["layer"] == 0:
        return a["base_rows"] * season
    return sum(_rows(p, day) for p in a["parents"]) * (0.98 if a["layer"] == 1 else 0.35 if a["layer"] == 2 else 0.5 if a["layer"] == 3 else 0.02)


def build(seed=13, days=HISTORY, n_incidents=9):
    """-> {catalog, profiles: [day -> {asset: profile}], incidents: [{kind, root, start, end, affected}], runs, blips}."""
    rng = random.Random(seed)
    cat = catalog()
    raws = [n for n, a in cat.items() if a["layer"] == 0]
    incidents, busy = [], set()
    while len(incidents) < n_incidents:
        kind = FAILURES[len(incidents) % len(FAILURES)]
        pool = [f"raw.{k}" for k in CATEGORICAL] if kind == "category_disappearance" else ["int_pipeline", "int_revenue", "int_usage", "mart_retention"] if kind == "broken_join" else raws
        root, start = rng.choice(pool), rng.randrange(35, days - 3)
        length = rng.choice([1, 1, 2, 3])
        if any(d in busy for d in range(start - 2, start + length + 2)):
            continue                                                             # keep incidents apart in time so each has a clean answer
        busy.update(range(start, start + length))
        incidents.append({"kind": kind, "root": root, "start": start, "end": start + length - 1})
    profiles = []
    for day in range(days):
        active = [(i["kind"], i["root"]) for i in incidents if i["start"] <= day <= i["end"]]
        profiles.append(profiles_for_day(cat, day, active))
    clean = [profiles_for_day(cat, d) for d in range(days)]
    for i in incidents:                                                          # ground truth: every asset whose profile differs from the undisturbed one
        i["affected"] = sorted({n for d in range(i["start"], i["end"] + 1) for n in cat if _differs(profiles[d][n], clean[d][n])})
    blips = []
    for _ in range(25):                                                          # harmless one-metric wobbles that a noisy monitor would page on
        name, day = rng.choice(list(cat)), rng.randrange(35, days)
        if not any(i["start"] - 1 <= day <= i["end"] + 1 for i in incidents):
            f = rng.choice([0.86, 1.15])
            profiles[day][name]["row_count"] = int(profiles[day][name]["row_count"] * f)
            profiles[day][name]["metric_value"] = round(profiles[day][name]["metric_value"] * f, 1)
            blips.append((name, day))
    runs = []
    for day in range(days):
        for dag in sorted({a["dag"] for a in cat.values()}):
            stale = [i for i in incidents if i["kind"] == "stale_source" and i["start"] <= day <= i["end"] and cat[i["root"]]["dag"] == dag]
            deploy = [i for i in incidents if i["kind"] in ("schema_rename", "broken_join", "timezone_shift") and i["start"] == day and cat[i["root"]]["dag"] == dag]
            runs.append({"dag": dag, "day": day, "status": "failed" if stale else "success", "code_version": f"v{1 + sum(1 for i in incidents if i['kind'] in ('schema_rename', 'broken_join', 'timezone_shift') and i['start'] <= day and cat[i['root']]['dag'] == dag)}",
                         "deployed": bool(deploy) or (rng.random() < 0.04)})
    return {"catalog": cat, "profiles": profiles, "incidents": incidents, "runs": runs, "blips": blips, "days": days}


def _differs(a, b):
    return (abs(a["row_count"] - b["row_count"]) > 0.03 * max(1, b["row_count"]) or abs(a["freshness_lag_min"] - b["freshness_lag_min"]) > 120 or a["schema_hash"] != b["schema_hash"]
            or abs(a["metric_value"] - b["metric_value"]) > 0.03 * max(1.0, abs(b["metric_value"])) or any(abs(a["null_rates"].get(c, 0) - v) > 0.2 for c, v in b["null_rates"].items())
            or any(abs(a["distributions"].get(c, {}).get(k, 0) - s) > 0.06 for c, d in b["distributions"].items() for k, s in d.items()))


def manifest(cat=None):
    """The catalog as a dbt-style manifest plus Airflow-style DAGs: what the metadata collectors would fetch."""
    cat = cat or catalog()
    key = lambda n: ("source." if cat[n]["layer"] == 0 else "exposure." if cat[n]["layer"] == 4 else "model.") + n      # noqa: E731
    nodes = {key(n): {"name": n, "resource_type": "source" if a["layer"] == 0 else "exposure" if a["layer"] == 4 else "model", "depends_on": {"nodes": [key(p) for p in a["parents"]]},
                      "columns": {c: {"name": c} for c in a.get("columns", [])}, "meta": {"owner": a["owner"], "criticality": a["criticality"], "layer": a["layer"], "materialized": a["type"]}}
             for n, a in cat.items()}
    dags = {}
    for n, a in cat.items():
        dags.setdefault(a["dag"], []).append(n)
    return {"metadata": {"dbt_schema_version": "synthetic-v1"}, "nodes": nodes, "dags": [{"dag_id": d, "schedule": "@daily", "tasks": sorted(t)} for d, t in sorted(dags.items())]}


def parse_manifest(m):
    """lineage-service input: -> (assets [{name, type, owner, criticality, layer, columns, dag}], edges [(parent, child)])."""
    dag_of = {t: d["dag_id"] for d in m["dags"] for t in d["tasks"]}
    by_key = {k: v["name"] for k, v in m["nodes"].items()}
    assets = [{"name": v["name"], "type": v["meta"]["materialized"], "owner": v["meta"]["owner"], "criticality": v["meta"]["criticality"], "layer": v["meta"]["layer"],
               "columns": list(v["columns"]), "dag": dag_of.get(v["name"])} for v in m["nodes"].values()]
    edges = [(by_key[p], v["name"]) for v in m["nodes"].values() for p in v["depends_on"]["nodes"] if p in by_key]
    return assets, edges
