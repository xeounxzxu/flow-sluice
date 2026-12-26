# Status reporting

`FlowSluice.status()` reports, per bound topic, the desired state, the observed state on this
instance (`RUNNING`, `PAUSING`, `PAUSED`, `RESUMING`, `UNASSIGNED`), and the stored policy.

## Sub-features

- `status-default` shows `RUNNING RUNNING -` for a topic with no stored row.
- `status-policy` shows the version and the author of the last decision.
- `status-unassigned` shows `UNASSIGNED` when the listener holds no partition of the topic.

## How to get to it (user POV)

- Call `flowSluice.status()` from application code.

## Driving it with verify.sh

Preconditions:

- A freshly launched instance, with no policy rows.

- **Default.** Run `verify.sh status`. Both lines read `RUNNING	RUNNING	-`.
- **After a decision.** Run `verify.sh pause orders-b "status journey" carol`, then `verify.sh status`. The `orders-b` line reads `PAUSED	PAUSED	v1 by=carol` once the pause applies.
- **Unassigned.** Run `verify.sh app-stop`, then `verify.sh app-start`, and call `verify.sh status` immediately after `app-stop` returns. The call fails because the app is down. That is expected, since status is per instance. After `app-start`, no line reads `UNASSIGNED`.
- **Proof.** Run `verify.sh snapshot status`, then `verify.sh resume orders-b`.

## Gotchas

- Status describes this instance only. Another instance can be `PAUSING` while this one is `PAUSED`.
- `PAUSING` can appear for one poll cycle right after a pause. Wait with `wait-state` instead of asserting on the first read.
