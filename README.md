# Distributed Cache Stale-Read Diagnostic

A deterministic 12-node cache-cluster simulator that tests three competing causes of stale reads during rolling restarts:

1. partition/rebalancing timing
2. stale replica promotion before catch-up
3. client connection pool retaining a dead node

Controlled root cause:
A latest write commits to the primary, the selected failover replica is still one version behind, and the primary restarts before replica catch-up. Buggy failover checks that the candidate is alive but not that it is current, so the stale replica is promoted and serves an older value.

Fix:
Only promote replicas whose catch-up state is complete, choose the highest-version eligible replica, and fail closed if no current replica exists.

The harness keeps the original race as a regression test and runs rolling-restart stress under deterministic write timing.

Run:
python cache_diag.py --out diagnostic_output
pytest -q

This is a controlled reproduction. Real production attribution should feed actual replication offsets, promotion events, restart timestamps, client connection telemetry, and per-key versions into the same classification model.
