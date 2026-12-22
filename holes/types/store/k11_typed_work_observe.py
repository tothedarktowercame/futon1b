#!/usr/bin/env python3
"""Observe typed mission objects while retaining the Account-placement hole."""

import hashlib
import json
import subprocess
import sys
import urllib.error
import urllib.request

ENDPOINT = "http://127.0.0.1:7073/api/alpha/entities?type=mission/doc&limit=2"
BROAD = "http://127.0.0.1:7073/api/alpha/entities?limit=1"


def get(url):
    with urllib.request.urlopen(url, timeout=60) as response:
        return response.status, response.read()


def refused(url):
    try:
        status, body = get(url)
        return status, body
    except urllib.error.HTTPError as error:
        return error.code, error.read()


status1, body1 = get(ENDPOINT)
status2, body2 = get(ENDPOINT)
parsed = subprocess.run(
    ["bb", "-e",
     "(require '[cheshire.core :as j]) (print (j/generate-string (clojure.edn/read-string (slurp *in*))))"],
    input=body1, capture_output=True, timeout=30,
)
if parsed.returncode:
    raise RuntimeError("could not parse futon1b EDN response: "
                       + parsed.stderr.decode(errors="replace"))
data = json.loads(parsed.stdout)
rows = data.get("entities", data.get("items", []))
if not isinstance(rows, list) or not rows:
    raise RuntimeError("typed mission query returned no sample entities")

def entity_body(row):
    return row.get("entity", row.get("doc", row))

samples = [entity_body(row) for row in rows]
ids = [str(row.get("entity/id", row.get("xt/id", row.get("id", ""))))
       for row in samples]
missing = sorted({key for row in samples for key in ("title", "status", "phase")
                  if ("mission/" + key) not in row.get("entity/props", {})})
broad_status, broad_body = refused(BROAD)
stable = body1 == body2 and all(ids)
count = data.get("count", data.get("total", 0))
refusal_text = broad_body.decode("utf-8", errors="replace")
refused_typed = broad_status == 400 and "requires ?type" in refusal_text
if not (status1 == status2 == 200 and stable and count > 0 and refused_typed):
    raise RuntimeError("K11 live checks failed")

digest = hashlib.sha256(body1).hexdigest()
certificate = {
    "certificate/type": "hazel/k11-typed-work",
    "endpoint": ENDPOINT,
    "first-read-sha256": digest,
    "second-read-sha256": hashlib.sha256(body2).hexdigest(),
    "entity-count": count,
    "sample-stable-ids": ids,
    "sample-missing-fields": missing,
    "broad-read-status": broad_status,
    "broad-read-error": refusal_text,
    "claim": "typed-mission-population-live-and-repeatable",
    "open": "account-consumption-not-observed",
}
print(json.dumps(certificate, ensure_ascii=False, sort_keys=True), file=sys.stderr)
print(f"let mission_entity_count = {int(count)} in")
print(f"let sample_id_count = {len(ids)} in")
print(f"let repeat_read_same = {'true' if stable else 'false'} in")
print(f"let incomplete_sample_field_count = {len(missing)} in")
print(f"let untyped_broad_read_status = {broad_status} in")
print("let account_consumes_mission_docs = ¿ in")
print("let typed_population_live = mission_entity_count > 0 && sample_id_count > 0 &&")
print("  repeat_read_same && untyped_broad_read_status == 400 in")
print("(typed_population_live, mission_entity_count, sample_id_count,")
print(" incomplete_sample_field_count, untyped_broad_read_status,")
print(" account_consumes_mission_docs, \"live-store-human-room-placement\")")
