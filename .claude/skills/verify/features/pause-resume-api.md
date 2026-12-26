# Pause and resume a topic from code

An application calls `FlowSluice.pause` or `FlowSluice.resume` on the injected bean. The paused
topic stops delivering while the listener's other topics keep flowing. After the resume, every held
record arrives exactly once.

## Sub-features

- `api-pause` persists a PAUSED policy and pauses only that topic on this instance at once.
- `api-isolation` keeps the other topic on the same listener delivering.
- `api-resume` delivers every held record, none lost and none duplicated.
- `api-version` raises the policy version by one on every call.

## How to get to it (user POV)

- Call `flowSluice.pause(ConsumptionTarget.of("orders-group", "orders-a"), by, reason)` from application code.
- Call `flowSluice.resume(...)` with the same target.

## Driving it with verify.sh

Preconditions:

- The baseline holds, and no journey used the prefixes `apiA` or `apiB`.

- **Pause.** Run `verify.sh pause orders-a "api journey" alice`. Output is `orders-group/orders-a PAUSED v1` on a fresh instance. `verify.sh wait-state orders-a PAUSED 5` succeeds.
- **Produce to both topics.** Run `verify.sh produce orders-a apiA 20` and `verify.sh produce orders-b apiB 20`.
- **Hold and flow.** Wait 5 seconds. `verify.sh consumed orders-a apiA` shows `delivered=0`. `verify.sh consumed orders-b apiB` shows `delivered=20 duplicates=0`. Run `verify.sh snapshot api-pause`.
- **Resume.** Run `verify.sh resume orders-a "done" alice`. The version is one higher than the pause. `verify.sh wait-state orders-a RUNNING 5` succeeds.
- **Proof.** `verify.sh consumed orders-a apiA` shows `delivered=20 distinct=20 duplicates=0`. Run `verify.sh snapshot api-resume`. Its policy row reads `RUNNING` with `updated_by` set to `alice`.

## Gotchas

- `pause` applies on this instance immediately, so a test that checks right after the call does not prove that other instances pick it up. Use `sql-control` for the polling path.
- A topic name outside the binding is still written to the table but changes nothing on this listener. Check the row and the `status` line together.
