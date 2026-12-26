# Restart while paused

An application that restarts, or receives partitions in a rebalance, while a topic is paused must
not deliver a single record from that topic. It resumes normally afterwards. This is the riskiest
path, because Spring Kafka creates new consumers on every start.

## Sub-features

- `restart-hold` delivers nothing from a paused topic after the app restarts.
- `restart-resume` delivers every record produced while the app was down, exactly once.

## How to get to it (user POV)

- Deploy or restart the application while a topic is paused.

## Driving it with verify.sh

Preconditions:

- The baseline holds, and no journey used the prefixes `rsA` or `rsB`.

- **Pause.** Run `verify.sh pause orders-a "restart journey"` and `verify.sh wait-state orders-a PAUSED 5`.
- **Stop the app.** Run `verify.sh app-stop`. The broker and H2 stay up.
- **Produce while down.** Run `verify.sh produce orders-a rsA 30` and `verify.sh produce orders-b rsB 30`.
- **Start the app.** Run `verify.sh app-start`, which returns once partitions are assigned. `verify.sh wait-state orders-a PAUSED 10` succeeds.
- **Hold.** Wait 5 seconds. `verify.sh consumed orders-a rsA` shows `delivered=0`, and `verify.sh consumed orders-b rsB` shows `delivered=30`. Run `verify.sh snapshot restart-hold`.
- **Proof.** Run `verify.sh resume orders-a`, then wait for `RUNNING`. `verify.sh consumed orders-a rsA` shows `delivered=30 distinct=30 duplicates=0`. Run `verify.sh snapshot restart-resume`.

## Gotchas

- `delivered=0` in the hold step is the whole claim. Any count above 0 is a failure, even when the resume step passes.
- `app-start` waits for assignment, so the first poll after the rebalance has already happened when the hold check runs. Counting right away is valid.
- Proven on 2026-12-26 through the Java API pause: 0 of 30 delivered after the restart, then 30 of 30 with 0 duplicates after resume.
