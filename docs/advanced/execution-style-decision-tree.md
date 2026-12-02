# Which execution style should I use?

Use this decision tree for choosing between `run`, `trace`, and `scenario`
surfaces.

```text
Start
 |
 +-- Is the step an external CLI command, script, or binary?
 |      |
 |      +-- Standalone step (owns its own run) --> Use `consist exec` (CLI) or `tracker.exec(...)` (Python; pass `cache_mode="reuse"` + `outputs={...}` for caching)
 |      +-- Inside a `scenario(...)` --> Use `sc.exec(...)`
 |      +-- Invoked inside a Python `run(...)` / `run_with_config_overrides(...)` step --> Use `consist.run_subcommand(...)` or `tracker.run_subcommand(...)`
 |
 +-- Is this a multi-step workflow with dependencies between steps?
 |      |
 |      +-- Yes --> Use scenario(...)
 |      |            |
 |      |            +-- Should this step skip user code on cache hit?
 |      |            |      |
 |      |            |      +-- Yes --> sc.run(...)
 |      |            |      +-- No  --> sc.trace(...)
 |      |            |
 |      |            +-- Need step-to-step artifacts? Use consist.ref/refs(...)
 |      |
 |      +-- No --> Single-step execution
 |                 |
 |                 +-- Should user code skip execution on cache hit?
 |                 |      |
 |                 |      +-- Yes --> tracker.run(...)
 |                 |      +-- No  --> tracker.trace(...)
 |                 |
 |                 +-- Need explicit object wiring (library/app code)?
 |                        |
 |                        +-- Yes --> tracker.run(...) / tracker.trace(...)
 |                        +-- No  --> consist.run(...) / consist.trace(...) (deprecated compatibility wrappers)
 |
 +-- Need manual lifecycle split across call sites?
        |
        +-- Use begin_run/end_run (Advanced only)
        |
        +-- Need the same lifecycle as a context manager in one call site?
               |
               +-- Use start_run(...) (Advanced only)
```

## Rule of thumb

- Prefer **`exec`** for external CLI commands, non-Python scripts, and black-box binaries.
- Prefer **`run`** for expensive deterministic steps.
- Prefer **`trace`** for diagnostics, side effects, and always-execute blocks.
- Prefer **`scenario`** whenever steps depend on each other.
- Use manual lifecycle APIs only when integration architecture requires it.
