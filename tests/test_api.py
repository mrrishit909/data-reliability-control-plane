"""Integration, end-to-end and security tests against a real Postgres."""
import pytest

from core import db, scenario
from dr import world

from .conftest import bearer

ENG, VIEWER, ADMIN, OTHER = bearer("acme", "engineer"), bearer("acme", "viewer"), bearer("acme", "admin"), bearer("other", "engineer")


@pytest.fixture(scope="module")
def demo(client):
    results, _ = scenario.run(client)
    return results


def asset_id(client, name, headers=VIEWER):
    return client.get("/v1/assets", params={"name": name}, headers=headers).json()["items"][0]["id"]


def test_seed_found_the_planted_failures(seeded):
    acme = seeded["acme"]
    assert acme["incidents_found"] >= len(acme["world"]["incidents"])


def test_demo_journey(demo):
    cat = world.catalog()
    assert demo["disc"]["assets"] == 72 and demo["disc"]["new_edges"] == 0                      # discovery over an already-discovered warehouse changes nothing
    assert demo["lin"]["upstream"] == 28 and not any(n["anomalous"] for n in demo["lin"]["nodes"])
    assert demo["adv"]["pipeline_runs"]["failed"] == 0 and len(demo["adv"]["incidents"]) == 1    # every job said success; one incident, not ten alerts
    expected = {"raw.crm_opportunities"} | world.descendants(cat, "raw.crm_opportunities")
    assert {a["asset"] for a in demo["anom"]["items"]} == expected and demo["anom"]["count"] == demo["inc"]["anomalies_grouped"]
    assert demo["prof"]["latest"]["distributions"]["stage"]["won"] == 0 and any(s["metric"] == "distribution:stage" for s in demo["anom"]["items"][0]["evidence"]["signals"])
    b = demo["blast"]
    assert b["origins"] == ["raw.crm_opportunities"] and {i["name"] for i in b["items"]} == expected and "dash.executive_revenue" in b["critical"] and "bi-team" in b["owners_to_notify"]
    d = demo["diag"]
    assert d["root_cause"]["asset"] == "raw.crm_opportunities" and d["root_cause"]["owner"] == "sales-ops" and d["baseline_loudest_alert"] != "raw.crm_opportunities"
    assert demo["early"]["code"] == "not_recovered"
    assert demo["heal"]["anomalies"] == 0 and demo["con"]["passed_now"] and demo["res"]["status"] == "resolved" and demo["res"]["contracts"][0]["passed"]
    assert not any(n["anomalous"] for n in demo["lin2"]["nodes"])
    assert demo["audit"]["chain_valid"] and {"discovery.completed", "warehouse.day_processed", "incident.diagnosed", "contract.created", "incident.resolved"} <= {e["action"] for e in demo["audit"]["events"]}


@pytest.mark.parametrize("kind,root", [("stale_source", "raw.billing_invoices"), ("schema_rename", "raw.product_events"), ("duplicated_ingestion", "raw.marketing_spend"),
                                       ("broken_join", "int_revenue"), ("timezone_shift", "raw.support_tickets")])
def test_other_failures_are_traced_to_their_origin_and_block_resolution_until_fixed(client, demo, kind, root):
    adv = client.post("/v1/simulator:advance", headers=ENG, json={"failures": [{"kind": kind, "asset": root}]}).json()
    inc = max(adv["incidents"], key=lambda i: len(i["assets"]))
    top = client.post(f"/v1/incidents/{inc['id']}:diagnose", headers=ENG).json()["candidates"]
    assert root in [c["asset"] for c in top[:3]], (kind, [c["asset"] for c in top[:3]])
    again = client.post("/v1/simulator:advance", headers=ENG, json={"failures": [{"kind": kind, "asset": root}]}).json()      # still broken the next day
    assert client.post(f"/v1/incidents/{inc['id']}:resolve", headers=ENG).status_code == 409 or not again["anomalies"]
    for _ in range(3):      # fixed; a failure can leave a day or two of echo (late data catching up)
        client.post("/v1/simulator:advance", headers=ENG, json={"failures": []})
    for i in client.get("/v1/incidents", headers=VIEWER).json()["items"]:
        assert client.post(f"/v1/incidents/{i['id']}:resolve", headers=ENG).status_code == 200
    assert client.get("/v1/incidents", headers=VIEWER).json()["incidents"] == 0


def test_a_failing_contract_blocks_resolution(client, demo):
    raw = asset_id(client, "raw.crm_opportunities")
    adv = client.post("/v1/simulator:advance", headers=ENG, json={"failures": [{"kind": "category_disappearance", "asset": "raw.crm_opportunities"}]}).json()
    inc = adv["incidents"][0]["id"]
    checks = client.get(f"/v1/assets/{raw}/profile", headers=VIEWER).json()["contracts"]
    assert checks and not checks[0]["passed"] and "won" in checks[0]["message"]      # the contract from the demo now catches it at the source
    assert client.post(f"/v1/incidents/{inc}:resolve", headers=ENG).status_code == 409
    client.post("/v1/simulator:advance", headers=ENG, json={"failures": []})
    assert client.post(f"/v1/incidents/{inc}:resolve", headers=ENG).json()["status"] == "resolved"


def test_advance_is_idempotent_with_a_key(client, demo):
    h = {**ENG, "Idempotency-Key": "advance-once"}
    a = client.post("/v1/simulator:advance", headers=h, json={"failures": []}).json()
    b = client.post("/v1/simulator:advance", headers=h, json={"failures": []}).json()
    assert a == b
    assert client.post("/v1/simulator:advance", headers=h, json={"failures": [{"kind": "stale_source", "asset": "raw.crm_leads"}]}).status_code == 422      # same key, different request
    with db.tx() as c:
        assert c.execute("SELECT max(current_day) AS d FROM data_sources").fetchone()["d"] == a["day"]


def test_validation(client, demo):
    raw = asset_id(client, "raw.crm_opportunities")
    assert client.post("/v1/contracts", headers=ENG, json={"asset_id": raw, "contract_type": "freshness", "definition": {}}).json()["code"] == "invalid_contract"
    assert client.post("/v1/contracts", headers=ENG, json={"asset_id": raw, "contract_type": "regex", "definition": {}}).status_code == 422
    assert client.post("/v1/simulator:advance", headers=ENG, json={"failures": [{"kind": "meteor", "asset": "raw.crm_leads"}]}).status_code == 422
    assert client.post("/v1/simulator:advance", headers=ENG, json={"failures": [{"kind": "stale_source", "asset": "nope"}]}).status_code == 404
    assert client.post("/v1/sources", headers=ENG, json={"name": "second", "source_type": "warehouse+dbt+airflow"}).json()["code"] == "source_exists"
    assert client.get("/v1/slo", headers=VIEWER).json()["of"] == 13


@pytest.mark.parametrize("headers,method,path,body,expected", [
    ({}, "GET", "/v1/incidents", None, 401),
    (VIEWER, "POST", "/v1/discovery:run", None, 403),
    (VIEWER, "POST", "/v1/simulator:advance", {"failures": []}, 403),
    (VIEWER, "POST", "/v1/contracts", {}, 403),
    (VIEWER, "GET", "/v1/audit", None, 403),
    (ENG, "GET", "/v1/audit", None, 403),
    (VIEWER, "GET", "/v1/incidents", None, 200),
    (ADMIN, "GET", "/v1/audit", None, 200),
])
def test_authorization(client, demo, headers, method, path, body, expected):
    assert client.request(method, path, headers=headers, json=body).status_code == expected


def test_tenant_isolation(client, demo):
    inc, raw = demo["inc"]["items"][0]["id"], demo["raw"]["items"][0]["id"]
    assert client.get(f"/v1/incidents/{inc}/blast-radius", headers=OTHER).status_code == 404
    assert client.post(f"/v1/incidents/{inc}:diagnose", headers=OTHER).status_code == 404
    assert client.get(f"/v1/assets/{raw}/profile", headers=OTHER).status_code == 404 and client.get(f"/v1/assets/{raw}/lineage", headers=OTHER).status_code == 404
    assert client.post("/v1/contracts", headers=OTHER, json={"asset_id": raw, "contract_type": "freshness", "definition": {"max_lag_minutes": 1}}).status_code == 404
    theirs = asset_id(client, "raw.crm_opportunities", OTHER)
    assert theirs != raw and client.get(f"/v1/assets/{theirs}/profile", headers=OTHER).json()["contracts"] == []
    with db.tx() as c:
        before = c.execute("SELECT current_day FROM data_sources ORDER BY current_day").fetchall()
    client.post("/v1/simulator:advance", headers=OTHER, json={"failures": [{"kind": "stale_source", "asset": "raw.crm_leads"}]})
    with db.tx() as c:
        after = c.execute("SELECT current_day FROM data_sources ORDER BY current_day").fetchall()
    assert [a["current_day"] - b["current_day"] for a, b in zip(after, before)] == [1, 0]      # only their warehouse moved
    assert client.get("/v1/anomalies", headers=VIEWER).json()["count"] == 0
