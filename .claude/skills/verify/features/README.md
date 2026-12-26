# FlowSluice verification map

This directory is the maintained source for verifying FlowSluice's user-facing behavior through the
host app in `../harness`. Read this index first, then use the matching feature file as the recipe.

| Feature | File |
| --- | --- |
| Pause and resume a topic from code | [pause-resume-api.md](pause-resume-api.md) |
| Pause and resume from SQL | [sql-control.md](sql-control.md) |
| Restart while paused | [restart-while-paused.md](restart-while-paused.md) |
| Status reporting | [status.md](status.md) |

## Baseline preconditions

- `verify.sh build` ran after the last library change.
- `verify.sh launch` started this instance, and `verify.sh doctor` prints `doctor: healthy`.
- `verify.sh status` shows both topics `RUNNING RUNNING`, unless a recipe says otherwise.

## Driving conventions

- Run every command from the repo root as `.claude/skills/verify/verify.sh <command>`. The recipes
  shorten this to `verify.sh`.
- Use a value prefix no earlier journey used (for example the feature ID), and count with
  `verify.sh consumed TOPIC PREFIX`.
- Return a topic you paused to `RUNNING` before the next journey.

## Proof and skip reporting

- Record the feature ID and the entry point (API, SQL, restart) with every snapshot label.
- Report an entry point you could not reach with the command you ran and the unmet precondition.
- Do not report SQL control as verified through the API path, or the reverse.

## Feature entry contract

Each feature file has an H1 title and one paragraph, then four H2 sections in this order:
`Sub-features`, `How to get to it (user POV)`, `Driving it with verify.sh`, `Gotchas`.
