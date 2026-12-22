# K11 typed-work child room

This child performs two bounded reads of the live futon1b `mission/doc`
population, compares their bytes and stable IDs, preserves missing fields as
missing, and verifies that the same endpoint refuses an untyped broad read
with HTTP 400.

The live typed population is evidence for “designs and unfinished work as
typed objects.” It is not evidence that Keep an Account consumes those
objects. `account_consumes_mission_docs` therefore remains a Hazel hole until
a stage edge or route receipt is observed.

Run:

```sh
cd /home/joe/hazel
python3 demo/k11_typed_work_observe.py 2>/tmp/k11-cert.json |
  OPAMSWITCH=hazel-5.2 opam exec -- \
  ./hazel headless-session - demo/k11-typed-work-look.ndjson
```
