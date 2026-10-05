"""anomaly-engine, incident-correlator, root-cause-engine, blast radius and data contracts. Pure functions over profiles and lineage.

A profile is one asset's statistics for one day: row_count, freshness_lag_min, null_rates, distributions, metric_value, schema_hash.
"""
import math
from collections import defaultdict

VERSION = "reliability-1.0.0"
PSI_ALERT, LAG_ALERT_MIN, MIN_HISTORY = 0.25, 6 * 60, 21


# ---------------------------------------------------------------- anomaly-engine

def _robust(history):
    xs = sorted(history)
    med = xs[len(xs) // 2]
    mad = sorted(abs(x - med) for x in xs)[len(xs) // 2]
    return med, max(1.4826 * mad, 0.02 * abs(med), 1e-9)          # floor the spread: a perfectly flat history must not make everything an outlier


def seasonal_z(value, history, weekday_history):
    """Robust z-score against the same weekday in recent weeks (falls back to all recent days when there are too few)."""
    med, spread = _robust(weekday_history if len(weekday_history) >= 4 else history)
    return (value - med) / spread


def psi(expected, actual, eps=1e-4):
    """Population stability index between two categorical distributions. Above 0.25 is conventionally a major shift."""
    keys = set(expected) | set(actual)
    return sum((max(actual.get(k, 0), eps) - max(expected.get(k, 0), eps)) * math.log(max(actual.get(k, 0), eps) / max(expected.get(k, 0), eps)) for k in keys)


def detect(history, today, day):
    """history: [(day index, profile)] oldest first for one asset; today: its profile for `day`.
    -> list of signals [{metric, score, detail}]. The asset is anomalous if `verdict(signals)` says so."""
    if len(history) < MIN_HISTORY:
        return []
    recent = history[-28:]
    same = [p for d, p in recent if d % 7 == day % 7]
    rows = [p["row_count"] for _, p in history[-35:]]
    ratios = sorted(rows[i] / max(rows[i - 7], 1) for i in range(7, len(rows)))                # week-over-week, same weekday
    growth = min(1.01, max(0.99, ratios[len(ratios) // 2] ** (1 / 7))) if ratios else 1.0       # median, so one bad week cannot bend the trend
    drift = growth ** 17.5                                                                     # the weekday median sits about 17.5 days back
    sig = []
    z = seasonal_z(today["row_count"] / drift, [p["row_count"] for _, p in recent], [p["row_count"] for p in same])
    if abs(z) > 3:
        med, _ = _robust([p["row_count"] for p in same])
        sig.append({"metric": "row_count", "score": round(abs(z), 1), "strong": abs(z) > 8, "detail": f"row volume {today['row_count']:,} against an expected {med * drift:,.0f} for this weekday ({today['row_count'] / max(med * drift, 1e-9) - 1:+.0%})"})
    per_row = lambda p: p["metric_value"] / max(p["row_count"], 1)      # noqa: E731  the business metric per row: independent of volume
    z = seasonal_z(per_row(today), [per_row(p) for _, p in recent], [per_row(p) for _, p in recent])
    if abs(z) > 4:
        med, _ = _robust([per_row(p) for _, p in recent])
        sig.append({"metric": "metric_value", "score": round(abs(z), 1), "strong": abs(z) > 8, "detail": f"business metric per row is {per_row(today) / max(med, 1e-9) - 1:+.0%} from normal while volume is not"})
    lag = today["freshness_lag_min"]
    if lag > LAG_ALERT_MIN:
        sig.append({"metric": "freshness", "score": round(lag / 60, 1), "strong": True, "detail": f"data is {lag / 60:.1f} hours old; usually {_robust([p['freshness_lag_min'] for _, p in recent])[0]:.0f} minutes"})
    prev = history[-1][1]
    if today["schema_hash"] != prev["schema_hash"]:
        gone, new = sorted(set(prev.get("columns", [])) - set(today.get("columns", []))), sorted(set(today.get("columns", [])) - set(prev.get("columns", [])))
        sig.append({"metric": "schema", "score": 10.0, "strong": True, "detail": f"schema changed: removed {gone or 'nothing'}, added {new or 'nothing'}"})
    for col, rate in today["null_rates"].items():
        base = _robust([p["null_rates"].get(col, 0.0) for _, p in recent])[0]
        if rate - base > 0.2:
            sig.append({"metric": f"nulls:{col}", "score": round((rate - base) * 10, 1), "strong": rate - base > 0.5, "detail": f"column '{col}' is {rate:.0%} empty; usually {base:.0%}"})
    for col, dist in today["distributions"].items():
        ref = defaultdict(float)
        for _, p in recent[-14:]:
            for k, v in p["distributions"].get(col, {}).items():
                ref[k] += v / min(14, len(recent))
        if ref:
            shift = psi(ref, dist)
            if shift > PSI_ALERT:
                missing = [k for k, v in ref.items() if v > 0.03 and dist.get(k, 0) < 0.002]
                sig.append({"metric": f"distribution:{col}", "score": round(shift, 2), "strong": True,
                            "detail": f"distribution of '{col}' shifted (PSI {shift:.2f})" + (f"; value{'s' if len(missing) > 1 else ''} {', '.join(repr(m) for m in missing)} stopped arriving" if missing else "")})
    return sig


def verdict(signals):
    """Ensemble rule: one strong signal, or two independent moderate ones. A lone moderate wobble is not an alert."""
    return any(s["strong"] for s in signals) or len({s["metric"].split(":")[0] for s in signals}) >= 2


def naive_detect(history, today):
    """Baseline: the classic three-sigma check on row count, with no weekday awareness."""
    xs = [p["row_count"] for _, p in history[-14:]]
    if len(xs) < 7:
        return False
    mean = sum(xs) / len(xs)
    sd = (sum((x - mean) ** 2 for x in xs) / len(xs)) ** 0.5
    return abs(today["row_count"] - mean) > 3 * max(sd, 1e-9)


# ---------------------------------------------------------------- lineage helpers

def graph(edges):
    up, down = defaultdict(set), defaultdict(set)
    for src, dst in edges:
        down[src].add(dst)
        up[dst].add(src)
    return up, down


def reach(adj, start):
    out, frontier = {}, [(start, 0)]
    while frontier:
        x, d = frontier.pop(0)
        for y in adj.get(x, ()):
            if y not in out:
                out[y] = d + 1
                frontier.append((y, d + 1))
    return out


# ---------------------------------------------------------------- incident-correlator

def correlate(anomalous, edges):
    """Group the day's anomalous assets into incidents: assets connected through lineage (directly, or through a shared
    anomalous relative) are one incident. -> list of sets."""
    up, down = graph(edges)
    anomalous = set(anomalous)
    parent = {a: a for a in anomalous}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a in anomalous:
        related = (set(reach(up, a)) | set(reach(down, a))) & anomalous
        for b in related:
            parent[find(a)] = find(b)
    groups = defaultdict(set)
    for a in anomalous:
        groups[find(a)].add(a)
    return sorted(groups.values(), key=lambda g: (-len(g), sorted(g)[0]))


# ---------------------------------------------------------------- root-cause-engine

def rank_root_causes(members, edges, signals, changes):
    """Score every anomalous asset (and its direct parents) as the possible origin of an incident.

    coverage:      share of the incident's assets that are downstream of the candidate (the origin explains everything below it)
    clean_parents: the origin's own inputs look healthy; a symptom has a sick parent
    own_evidence:  strength of the candidate's own anomaly
    change:        a failed run, deploy or schema change on the candidate that day
    signals: {asset: [signal]}; changes: {asset: [text]}.
    """
    up, down = graph(edges)
    members = set(members)
    cands = members | {p for m in members for p in up.get(m, ())}
    out = []
    for c in cands:
        below = set(reach(down, c))
        coverage = len((below | {c}) & members) / len(members)
        sick_parents = [p for p in up.get(c, ()) if p in members]
        own = max((s["score"] for s in signals.get(c, [])), default=0.0)
        change = changes.get(c, [])
        score = 0.45 * coverage + 0.3 * (0.0 if sick_parents else 1.0) * (1.0 if c in members else 0.3) + 0.15 * min(1.0, own / 6) + 0.1 * bool(change)
        out.append({"asset": c, "score": round(score, 3), "coverage": round(coverage, 2), "anomalous_parents": sorted(sick_parents), "own_signals": [s["detail"] for s in signals.get(c, [])],
                    "changes": change, "why": _why(c, coverage, sick_parents, signals.get(c, []), change, len(members))})
    return sorted(out, key=lambda r: (-r["score"], r["asset"]))


def _why(c, coverage, sick, sigs, change, n):
    parts = [f"{coverage:.0%} of the {n} affected assets are downstream of it"]
    parts.append("its own inputs look healthy" if not sick else f"but its input {sick[0]} is also anomalous, so it is probably a symptom")
    if sigs:
        parts.append("its own anomaly: " + sigs[0]["detail"])
    if change:
        parts.append("changed that day: " + change[0])
    return "; ".join(parts)


def baseline_root(members, signals):
    """Baseline: blame whichever asset has the loudest alert."""
    return max(members, key=lambda m: (max((s["score"] for s in signals.get(m, [])), default=0), m))


# ---------------------------------------------------------------- contracts

def check_contract(definition, profile):
    """-> (passed, message). Contract types: accepted_values, freshness, not_null, row_count_min."""
    t = definition["type"]
    if t == "accepted_values":
        dist = profile["distributions"].get(definition["column"], {})
        missing = [v for v in definition["values"] if dist.get(v, 0) < definition.get("min_share", 0.005)]
        extra = [v for v, s in dist.items() if v not in definition["values"] and s > 0]
        return (not missing and not extra, "all expected values present" if not missing and not extra else f"missing {missing}" + (f", unexpected {extra}" if extra else ""))
    if t == "freshness":
        ok = profile["freshness_lag_min"] <= definition["max_lag_minutes"]
        return ok, f"{profile['freshness_lag_min']:.0f} min old (limit {definition['max_lag_minutes']})"
    if t == "not_null":
        rate = profile["null_rates"].get(definition["column"], 0.0)
        return rate <= definition.get("max_null_rate", 0.05), f"{rate:.1%} empty (limit {definition.get('max_null_rate', 0.05):.0%})"
    if t == "row_count_min":
        return profile["row_count"] >= definition["min_rows"], f"{profile['row_count']:,} rows (minimum {definition['min_rows']:,})"
    raise ValueError(f"unknown contract type {t}")
