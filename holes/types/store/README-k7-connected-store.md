# K7 connected-store child room

This child verifies that `futon1b-zone.service` is active, performs two
identical bounded reads of the typed `mission/doc` population, retains the
store checkpoint and stable entity IDs, and requires an untyped broad read to
be refused with HTTP 400.

It also asks the live relation endpoint for outgoing relations from both
sampled mission IDs. At the observed run both returned zero relations.
Consequently the child certifies a live typed store with stable sampled IDs,
but leaves `cross_type_connection` open rather than treating co-location as
connectivity. `account_consumes_connected_store` is separately open because
no Account-stage route receipt was found.

Run:

```sh
cd /home/joe/hazel
python3 demo/k7_connected_store_observe.py 2>/tmp/k7-cert.json |
  OPAMSWITCH=hazel-5.2 opam exec -- \
  ./hazel headless-session - demo/k7-connected-store-look.ndjson
```
