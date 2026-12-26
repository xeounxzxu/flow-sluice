---
name: verify
description: Drive FlowSluice end to end in a real Spring Boot host app (embedded KRaft Kafka, H2 policy table, an unchanged @KafkaListener) and capture proof. Use it to confirm a change to pause, resume, offset preservation, SQL control, status, or restart and rebalance handling actually works, beyond unit tests.
---

# Verify FlowSluice

FlowSluice is a library, so its user surface is an application that adds the starter. This skill
ships that application in `harness/`: the Spring Boot starter, a DataSource on an H2 TCP server, and
a plain `@KafkaListener` with `id = "orders"`, `groupId = "orders-group"`, topics `orders-a` and
`orders-b` (3 partitions each, listener concurrency 3). Each delivered record is appended to
`consumed.log`. An HTTP control port calls the same `FlowSluice` bean a user's code would inject.

All commands go through one executable helper, run from the repo root:

```bash
.claude/skills/verify/verify.sh            # prints every command
```

No Docker and no Kafka install are needed. Java 17 is picked through `/usr/libexec/java_home -v 17`
and exported as `JAVA_HOME` for Gradle and the harness. Set `VERIFY_JAVA_HOME` to use another JDK. Avoid JDK 24 and later: the embedded Kafka 3.9 broker
is not tested there.

## Launch

```bash
.claude/skills/verify/verify.sh build     # after each library change: Gradle composite build of the library and harness/build/install/harness
.claude/skills/verify/verify.sh launch    # broker + H2, then the app; returns when ready
```

`launch` starts two processes from an empty state directory. The `broker` process runs the embedded
KRaft broker and the H2 TCP server. The `app` process runs Spring Boot. The policy table is created
by the starter (`initialize-schema` defaults to true). Launch prints
`app ready on http://127.0.0.1:19094` only after `GET /ready` returns 200. That means every bound
topic has assigned partitions, not just that the process answers. The broker writes its real
address, a random port, to `.verify/<name>/state/bootstrap`.

Isolation: `VERIFY_NAME` picks the instance directory and `VERIFY_PORT_BASE` (default 19090) the
ports (H2 = base+3, HTTP = base+4). Two instances run side by side with different values for both.
`launch` refuses to start when the instance is already running or a port is taken. Never drive an
instance this run did not start.

## Doctor

```bash
.claude/skills/verify/verify.sh doctor
```

Read-only. It checks that both pids are alive, that the Kafka, H2, and HTTP ports are owned by
those pids, that partitions are assigned, and that the policy table answers. Exit code 0 and
`doctor: healthy` mean the instance is worth driving. Run it first whenever anything looks off.

## Drive

| Action | Command | Observable result |
| --- | --- | --- |
| Pause through the Java API | `verify.sh pause orders-a "reason" alice` | `orders-group/orders-a PAUSED v<N>` |
| Resume through the Java API | `verify.sh resume orders-a` | `... RUNNING v<N>` |
| Operator SQL | `verify.sh sql "UPDATE flowsluice_policy SET ..."` | `updated 1`; SELECT prints tab-separated rows |
| Produce records | `verify.sh produce orders-a PREFIX 20` | `produced 20 to orders-a`; values `PREFIX0..PREFIX19` |
| Desired and observed state | `verify.sh status` | one line per topic: target, desired, observed, policy version |
| Wait for a state | `verify.sh wait-state orders-a PAUSED 10` | `orders-a is PAUSED`, or exit 1 on timeout |
| Count deliveries | `verify.sh consumed orders-a PREFIX` | `delivered=N distinct=N duplicates=0` |
| Restart the app only | `verify.sh app-stop`, then `verify.sh app-start` | broker, offsets, and policy rows survive |

Feature recipes are in [`features/README.md`](features/README.md). Use a fresh value prefix for
every journey, because `consumed.log` keeps records from earlier journeys.

## Evidence

Evidence lives in `.verify/<name>/evidence/` (gitignored) and survives cleanup.

- `consumed.log` holds every record the listener received, as `TOPIC<TAB>VALUE`.
- `verify.sh snapshot LABEL` writes `LABEL.txt` with the status lines, the `flowsluice_policy` rows,
  and delivery counts per topic. Take one snapshot after the action and one after the resulting
  state.
- App and broker logs are in `.verify/<name>/state/*.log`. They are removed on cleanup, so copy any
  log line you cite into the evidence directory first.

Proof standards:

- Drive the real user paths: the injected `FlowSluice` bean (the HTTP port is a thin wrapper around
  it), SQL on the policy table, real Kafka produce, and a real app restart.
- A pause proof needs both sides. The paused topic shows `delivered=0` while another topic on the
  same listener delivers.
- A resume proof shows `delivered` equal to the number produced and `duplicates=0`. That is the
  offset-preservation claim.
- Check the stored row with `verify.sh sql "SELECT * FROM flowsluice_policy"` alongside `status`.
- A negative claim ("nothing was delivered") needs a wait longer than `poll-interval` (1s). Use at
  least 5 seconds.

## Cleanup

```bash
.claude/skills/verify/verify.sh cleanup
```

Stops the app, then the broker, by the pids this run recorded, never by process name. Then it
removes `.verify/<name>/state` (Kafka data, H2 database, logs). The evidence directory stays. Run
cleanup after every failed attempt as well.
