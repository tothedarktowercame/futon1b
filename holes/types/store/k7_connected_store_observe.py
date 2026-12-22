#!/usr/bin/env python3
"""Measure K7 store identity, refusals, and whether sampled objects connect."""

import hashlib
import json
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

BASE = "http://127.0.0.1:7073/api/alpha"
ENTITIES = BASE + "/entities?type=mission/doc&limit=2"


def request(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def edn(body):
    parsed = subprocess.run(
        ["bb", "-e",
         "(require '[cheshire.core :as j]) (print (j/generate-string (clojure.edn/read-string (slurp *in*))))"],
        input=body, capture_output=True, timeout=30,
    )
    if parsed.returncode:
        raise RuntimeError(parsed.stderr.decode(errors="replace"))
    return json.loads(parsed.stdout)


service = subprocess.run(
    ["systemctl", "--user", "is-active", "futon1b-zone.service"],
    text=True, capture_output=True, timeout=10,
).stdout.strip()
status1, body1 = request(ENTITIES)
status2, body2 = request(ENTITIES)
entities = edn(body1)
rows = entities.get("entities", [])
ids = [row.get("entity/id", "") for row in rows]
checkpoint = entities.get("ent-index", {}).get("checkpoint", {})

relation_rows = []
for entity_id in ids:
    params = urllib.parse.urlencode({"from": entity_id, "limit": 5})
    status, body = request(BASE + "/relations?" + params)
    if status != 200:
        raise RuntimeError("relation lookup failed")
    relation_rows.extend(edn(body).get("relations", []))

broad_status, broad_body = request(BASE + "/entities?limit=1")
stable = body1 == body2 and len(ids) == 2 and all(ids)
refused = broad_status == 400 and b"requires ?type" in broad_body
if not (service == "active" and status1 == status2 == 200 and stable
        and checkpoint.get("id") and refused):
    raise RuntimeError("K7 stable-store checks failed")

digest = hashlib.sha256(body1).hexdigest()
certificate = {
    "certificate/type": "hazel/k7-connected-store",
    "service-state": service,
    "endpoint": ENTITIES,
    "first-read-sha256": digest,
    "second-read-sha256": hashlib.sha256(body2).hexdigest(),
    "entity-count": entities.get("count", 0),
    "sample-stable-ids": ids,
    "checkpoint": checkpoint,
    "sample-relation-count": len(relation_rows),
    "missing-type-status": broad_status,
    "claim": "one-live-typed-store-with-stable-sampled-ids",
    "open": ["sample-cross-type-connection-not-observed",
             "account-stage-consumption-not-observed"],
}
print(json.dumps(certificate, ensure_ascii=False, sort_keys=True), file=sys.stderr)
print(f"let entity_count = {int(entities.get('count', 0))} in")
print(f"let stable_id_count = {len(ids)} in")
print(f"let sample_relation_count = {len(relation_rows)} in")
print(f"let missing_type_status = {broad_status} in")
print("let repeat_read_same = true in")
print("let cross_type_connection = ¿ in")
print("let account_consumes_connected_store = ¿ in")
print("let stable_typed_store_live = entity_count > 0 && stable_id_count > 0 &&")
print("  repeat_read_same && missing_type_status == 400 in")
print("(stable_typed_store_live, entity_count, stable_id_count, sample_relation_count,")
print(" cross_type_connection, account_consumes_connected_store,")
print(" \"stable-store-live-connections-unwitnessed\")")
