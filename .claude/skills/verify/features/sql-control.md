# Pause and resume from SQL

An operator changes `flowsluice_policy` directly. Every instance picks the change up within
`poll-interval` (1s in the harness) without any call into the application.

## Sub-features

- `sql-insert-pause` inserts the first row for a topic as `PAUSED`.
- `sql-update-resume` switches an existing row back to running, in any letter case.
- `sql-invalid` rejects an unknown `desired_state`, and the instance keeps its last state.

## How to get to it (user POV)

- Run an `INSERT` or `UPDATE` on `flowsluice_policy` with any SQL client.

## Driving it with verify.sh

Preconditions:

- The baseline holds, no `orders-a` row exists yet (`verify.sh sql "SELECT * FROM flowsluice_policy"` prints nothing for it), and no journey used the prefixes `sqlA` or `sqlB`.

- **Insert a pause.** Run `verify.sh sql "INSERT INTO flowsluice_policy (consumer_group, destination, desired_state, version, updated_at, updated_by, reason) VALUES ('orders-group','orders-a','PAUSED',1,CURRENT_TIMESTAMP,'dba','sql journey')"`. Output is `updated 1`. `verify.sh wait-state orders-a PAUSED 10` succeeds.
- **Produce and hold.** Run `verify.sh produce orders-a sqlA 20` and `verify.sh produce orders-b sqlB 20`, then wait 5 seconds. Counts are `delivered=0` for `sqlA` and `delivered=20` for `sqlB`. Run `verify.sh snapshot sql-paused`.
- **Resume in lower case.** Run `verify.sh sql "UPDATE flowsluice_policy SET desired_state='running', version=version+1, updated_at=CURRENT_TIMESTAMP WHERE destination='orders-a'"`. `verify.sh wait-state orders-a RUNNING 10` succeeds.
- **Proof.** `verify.sh consumed orders-a sqlA` shows `delivered=20 distinct=20 duplicates=0`. Run `verify.sh snapshot sql-resumed`. The status line reads `RUNNING RUNNING v2 by=dba`.
- **Invalid value.** Pause again through SQL, then run `verify.sh sql "UPDATE flowsluice_policy SET desired_state='STOPPED' WHERE destination='orders-a'"`. After 5 seconds the status still reads `PAUSED PAUSED`, and `.verify/<name>/state/app.log` contains `Policy store unavailable; keeping last known desired state`. Restore with an UPDATE to `RUNNING`.

## Gotchas

- When an UPDATE matches no row, it prints `updated 0` and nothing changes. The first decision for a topic must be an INSERT, or one `verify.sh pause` call.
- `CURRENT_TIMESTAMP` in H2 is local time, while FlowSluice writes UTC. Do not compare `updated_at` across the two paths.
- The SQL journey was proven on 2026-12-26: 0 of 20 held while paused, then 20 of 20 delivered with 0 duplicates.
