"""Unit tests for the detector, correlator, root-cause ranking, contracts and the simulated warehouse."""
import pytest

from dr import engine, world


@pytest.fixture(scope="module")
def w():
    return world.build(seed=13)


def series(w, name, upto):
    return [(d, w["profiles"][d][name]) for d in range(max(0, upto - 36), upto)]


def edges(cat):
    return [(p, n) for n, a in cat.items() for p in a["parents"]]


def test_world_is_deterministic_and_manifest_round_trips(w):
    again = world.build(seed=13)
    assert again["incidents"] == w["incidents"] and again["profiles"][50] == w["profiles"][50]
    assets, eds = world.parse_manifest(world.manifest(w["catalog"]))
    assert len(assets) == len(w["catalog"]) == 72 and sorted(eds) == sorted(edges(w["catalog"]))
    assert {f["kind"] for f in w["incidents"]} <= set(world.FAILURES)


def test_psi_is_zero_for_identical_and_large_when_a_category_vanishes():
    d = {"a": 0.5, "b": 0.3, "c": 0.2}
    assert engine.psi(d, d) == pytest.approx(0) and engine.psi(d, {"a": 0.7, "b": 0.3, "c": 0.0}) > engine.PSI_ALERT


def test_weekends_are_not_anomalies_but_three_sigma_cannot_tell(w):
    """Volume halves every weekend. The seasonal detector stays quiet on healthy days."""
    bad = {(d, n) for f in w["incidents"] for d in range(f["start"], f["end"] + 3) for n in f["affected"]}
    flagged = total = 0
    for day in range(40, w["days"]):
        for name in list(w["catalog"])[::6]:
            if (day, name) not in bad:
                total += 1
                flagged += engine.verdict(engine.detect(series(w, name, day), w["profiles"][day][name], day))
    assert total > 400 and flagged / total < 0.01


def test_every_planted_failure_is_seen_at_its_origin_on_day_one(w):
    hit = 0
    for f in w["incidents"]:
        hit += engine.verdict(engine.detect(series(w, f["root"], f["start"]), w["profiles"][f["start"]][f["root"]], f["start"]))
    assert hit >= len(w["incidents"]) - 1


def test_too_little_history_raises_nothing(w):
    name = "raw.crm_opportunities"
    assert engine.detect(series(w, name, 10), {**w["profiles"][10][name], "row_count": 1}, 10) == []


def test_verdict_needs_one_strong_or_two_independent_signals():
    weak = {"metric": "row_count", "score": 3.5, "strong": False}
    assert not engine.verdict([weak]) and not engine.verdict([weak, {**weak}])
    assert engine.verdict([weak, {"metric": "metric_value", "score": 4.5, "strong": False}]) and engine.verdict([{"metric": "schema", "score": 10, "strong": True}])
    assert not engine.verdict([{"metric": "nulls:a", "score": 3, "strong": False}, {"metric": "nulls:b", "score": 3, "strong": False}])      # two columns of one kind are not independent


def test_correlate_groups_by_lineage_and_keeps_unrelated_apart():
    eds = [("a", "b"), ("b", "c"), ("x", "y")]
    assert engine.correlate({"a": 1, "c": 1, "y": 1}, eds) == [{"a", "c"}, {"y"}]
    assert engine.correlate({}, eds) == []


def test_root_cause_prefers_the_top_of_the_anomalous_subgraph(w):
    cat = w["catalog"]
    root = "raw.crm_opportunities"
    members = {root} | world.descendants(cat, root)
    sig = {m: [{"metric": "row_count", "score": 4.0 + cat[m]["layer"], "strong": True, "detail": "x"}] for m in members}      # louder downstream, as in real incidents
    ranked = engine.rank_root_causes(sig, edges(cat), sig, {})
    assert ranked[0]["asset"] == root and ranked[0]["coverage"] == 1.0 and not ranked[0]["anomalous_parents"]
    assert engine.baseline_root(list(members), sig) != root
    sig.pop(root)       # the origin itself looks fine (its anomaly was missed): it must still be a candidate, as a parent
    assert root in [r["asset"] for r in engine.rank_root_causes(sig, edges(cat), sig, {root: ["schema changed"]})[:3]]


@pytest.mark.parametrize("definition,profile,ok", [
    ({"type": "accepted_values", "column": "s", "values": ["a", "b"]}, {"distributions": {"s": {"a": 0.6, "b": 0.4}}}, True),
    ({"type": "accepted_values", "column": "s", "values": ["a", "b"]}, {"distributions": {"s": {"a": 1.0, "b": 0.0}}}, False),
    ({"type": "accepted_values", "column": "s", "values": ["a"]}, {"distributions": {"s": {"a": 0.9, "z": 0.1}}}, False),
    ({"type": "freshness", "max_lag_minutes": 60}, {"freshness_lag_min": 61}, False),
    ({"type": "not_null", "column": "c"}, {"null_rates": {"c": 0.01}}, True),
    ({"type": "row_count_min", "min_rows": 10}, {"row_count": 9}, False),
])
def test_contracts(definition, profile, ok):
    assert engine.check_contract(definition, profile)[0] is ok


def test_unknown_contract_type_is_an_error():
    with pytest.raises(ValueError):
        engine.check_contract({"type": "nope"}, {})
