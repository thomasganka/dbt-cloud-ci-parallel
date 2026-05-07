# dbt-cloud-ci-parallel-demo

Reference project showing how to wrap the **per-market parallel dbt Cloud
CI-job** pattern as a reusable Dagster Component, so each pipeline becomes
a small `defs.yaml` rather than copy-pasted Python.

> **Why CI jobs and not deployment jobs?** dbt Cloud deployment jobs do
> not allow concurrent runs of the same job. CI jobs do. Triggering the
> same CI job N times with different `steps_override` (one per market) is
> the documented workaround for parallel `dbt build` across markets. The
> operational risks of this pattern are dbt-side concerns the team using
> it has already accepted.

## What's in here

```
dbt-cloud-ci-parallel-demo/
├── pyproject.toml
├── src/dbt_cloud_ci_parallel_demo/
│   ├── components/
│   │   └── dbt_cloud_ci_job_component.py   # the Component class
│   └── defs/
│       ├── resources.py                    # DbtCloudResource (HTTP client + demo mode)
│       └── pipelines/
│           └── all_markets_build/
│               └── defs.yaml               # one Component instance, 5 markets
```

## Component DSL (`defs.yaml` schema)

```yaml
type: dbt_cloud_ci_parallel_demo.components.dbt_cloud_ci_job_component.DbtCloudCIJobComponent

attributes:
  pipeline_name: all_markets_build       # generates job/schedule/sensor names
  dbt_cloud_account_id: 12345
  dbt_cloud_ci_job_id: 678901            # the CI job to trigger N times
  markets: [uk, de, fr, it, es]          # one parallel branch per market
  selector: build_with_view_tests        # entry in your selectors.yml
  var_name: market                       # how the market is injected as a dbt var
  cron_schedule: "0 */6 * * *"           # optional; omit to disable scheduling
  poll_interval_seconds: 30
  poll_timeout_seconds: 1800
  api_retry:
    max_retries: 3
    delay_seconds: 10
  enable_failure_alerter: true
```

Per market, the Component generates one parallel branch:

```
submit_dbt_ci__<pipeline>__<market>  ──►  poll_dbt_ci__<pipeline>__<market>
```

Each `submit_*` op posts to:
```
POST /api/v2/accounts/{account_id}/jobs/{ci_job_id}/run/
{
  "cause": "Dagster <pipeline> (<market>)",
  "steps_override": [
    "dbt build --selector <selector> --vars '{\"<var_name>\": \"<market>\"}'"
  ]
}
```

The `steps_override` is the load-bearing part — it lets you reuse one
configured CI job across many markets without forking the job per market
in dbt Cloud.

## Running locally (no dbt Cloud account)

The default resource config has `demo_mode: true` (see
`src/dbt_cloud_ci_parallel_demo/defs/resources.py`), so the Component
runs end-to-end with simulated `trigger_ci_run` and `get_run_status`
responses.

```bash
uv sync
uv run dg dev
```

Open <http://localhost:3000>:
- **Jobs → all_markets_build_dbt_ci_parallel** — graph view shows 10 ops
  in 5 parallel pairs (one submit + one poll per market).
- **Launch Run.** Each branch independently submits a "CI run," polls
  with the simulator (mostly success, occasional simulated error to
  exercise the failure path), and either finishes or raises `Failure`
  with structured metadata (run_id, market, status_message).
- **Schedules / Sensors** — `all_markets_build_schedule` and
  `all_markets_build_failure_alerter` are scaffolded but `STOPPED` by
  default.

## Wiring it to your real dbt Cloud account

1. Set `DBT_CLOUD_API_TOKEN` in your environment.
2. In `src/dbt_cloud_ci_parallel_demo/defs/resources.py`, set
   `demo_mode=False` (or pull it from an env var).
3. Update the `defs.yaml` with your real `dbt_cloud_account_id`,
   `dbt_cloud_ci_job_id`, and the `selector` name from your dbt project's
   `selectors.yml`.
4. `uv run dg check defs` to validate the YAML, then `uv run dg dev` and
   launch a run.

The `submit_dbt_ci__*` ops will trigger the actual CI job; the
`poll_dbt_ci__*` ops will poll until each run reaches
`success` / `error` / `cancelled`.

## Extending

- **Add a new pipeline** with a different selector or market list:
  ```bash
  uv run dg scaffold defs \
    dbt_cloud_ci_parallel_demo.components.dbt_cloud_ci_job_component.DbtCloudCIJobComponent \
    pipelines/<new_pipeline_name>
  ```
  Edit the generated `defs.yaml` and reload.
- **Per-market overrides** (different selector for one market, different
  vars beyond the market dimension) — extend the Component's schema with
  a structured `markets` field (e.g. `list[MarketConfig]` instead of
  `list[str]`) and read overrides per branch.
- **Concurrency caps** — Dagster `tag_concurrency_limits` can limit how
  many of these run simultaneously across the whole deployment.

## Caveats

- This pattern submits one CI run per market. If your dbt Cloud account
  has a per-account or per-environment concurrent-run cap, you'll hit
  that limit before Dagster does — coordinate the market count with your
  dbt Cloud capacity.
- `steps_override` shape is whatever string list dbt Cloud will execute.
  If your existing production setup uses a different command shape (e.g.
  `dbt build` with multiple `--vars` or extra flags), update the
  `steps_override` template inside the Component.
