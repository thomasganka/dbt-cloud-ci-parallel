"""DbtCloudCIJobComponent — declarative wrapper for parallel dbt Cloud CI-job
execution across multiple markets / vars combinations.

Why CI jobs and not deployment jobs:
  dbt Cloud deployment jobs do not allow concurrent runs of the same job.
  CI jobs do. For per-market parallel `dbt build`, triggering the same CI
  job N times with different `steps_override` (one per market) is the
  documented workaround. dbt Cloud has listed the operational risks of
  this approach; teams using it have already accepted them.

What this component generates per instance:
  - One submit op per market (parallel fanout — markets do not block each
    other in submission).
  - One poll op per market (depends on its own submit op).
  - A single Job composing all 2N ops in parallel pairs.
  - An optional schedule.
  - A run_failure_sensor that surfaces aggregate pipeline failures.

Selectors note:
  Set `selector` to the name of the entry in your `selectors.yml` that
  encodes the views-vs-tables behavior you want (e.g. exclude views from
  build but keep their tests). The selector is added to `steps_override`
  on every run trigger, so you keep your existing dbt-side conventions.
"""

import time
from typing import TYPE_CHECKING

import dagster as dg

if TYPE_CHECKING:
    from dbt_cloud_ci_parallel_demo.defs.resources import DbtCloudResource


class _RetryConfig(dg.Model, dg.Resolvable):
    max_retries: int = 3
    delay_seconds: int = 10


class DbtCloudCIJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Parallel per-market dbt Cloud CI-job execution.

    Each `market` in the list becomes one parallel branch (submit + poll).
    All branches share the same dbt Cloud CI job; the per-market dimension
    is encoded via `--vars` in `steps_override`.
    """

    pipeline_name: str
    dbt_cloud_account_id: int
    dbt_cloud_ci_job_id: int
    markets: list[str]
    selector: str
    var_name: str = "market"
    cron_schedule: str | None = None
    poll_interval_seconds: int = 30
    poll_timeout_seconds: int = 1800
    api_retry: _RetryConfig = _RetryConfig()
    enable_failure_alerter: bool = True

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        api_retry = dg.RetryPolicy(
            max_retries=self.api_retry.max_retries,
            delay=self.api_retry.delay_seconds,
            backoff=dg.Backoff.EXPONENTIAL,
        )

        pipeline_name = self.pipeline_name
        account_id = self.dbt_cloud_account_id
        ci_job_id = self.dbt_cloud_ci_job_id
        selector = self.selector
        var_name = self.var_name
        poll_interval = self.poll_interval_seconds
        poll_timeout = self.poll_timeout_seconds

        # Build one (submit, poll) op pair per market. They get unique names
        # so they show up as distinct nodes in the job graph.
        op_pairs: list[tuple[dg.OpDefinition, dg.OpDefinition]] = []
        for market in self.markets:
            op_pairs.append(
                _build_market_ops(
                    pipeline_name=pipeline_name,
                    market=market,
                    selector=selector,
                    var_name=var_name,
                    account_id=account_id,
                    ci_job_id=ci_job_id,
                    api_retry=api_retry,
                    poll_interval=poll_interval,
                    poll_timeout=poll_timeout,
                )
            )

        @dg.job(
            name=f"{pipeline_name}_dbt_ci_parallel",
            description=(
                f"Triggers dbt Cloud CI job {ci_job_id} once per market "
                f"({len(self.markets)} markets) in parallel, polls each to "
                f"completion. Selector: `{selector}`."
            ),
            tags={"pipeline": pipeline_name, "kind": "dbt_cloud"},
        )
        def pipeline_job() -> None:
            for submit_op, poll_op in op_pairs:
                run_id = submit_op()
                poll_op(run_id)

        schedules: list[dg.ScheduleDefinition] = []
        if self.cron_schedule is not None:

            @dg.schedule(
                job=pipeline_job,
                cron_schedule=self.cron_schedule,
                name=f"{pipeline_name}_schedule",
                default_status=dg.DefaultScheduleStatus.STOPPED,
                description=(
                    f"Runs {pipeline_name}_dbt_ci_parallel on cron "
                    f"`{self.cron_schedule}`."
                ),
            )
            def pipeline_schedule(
                context: dg.ScheduleEvaluationContext,
            ) -> dg.RunRequest:
                return dg.RunRequest(
                    run_key=context.scheduled_execution_time.isoformat(),
                    tags={
                        "dagster/scheduled_execution_time": context.scheduled_execution_time.isoformat(),
                        "pipeline": pipeline_name,
                    },
                )

            schedules.append(pipeline_schedule)

        sensors: list[dg.SensorDefinition] = []
        if self.enable_failure_alerter:

            @dg.run_failure_sensor(
                name=f"{pipeline_name}_failure_alerter",
                description=(
                    f"Fires on any failed run of {pipeline_name}_dbt_ci_parallel."
                ),
                monitored_jobs=[pipeline_job],
                default_status=dg.DefaultSensorStatus.STOPPED,
            )
            def failure_alerter(context: dg.RunFailureSensorContext) -> None:
                run = context.dagster_run
                msg = context.failure_event.message if context.failure_event else "n/a"
                context.log.error(
                    f"PIPELINE FAILURE ({pipeline_name})\n"
                    f"  run_id:        {run.run_id}\n"
                    f"  status:        {run.status}\n"
                    f"  scheduled_for: {run.tags.get('dagster/scheduled_execution_time', 'manual')}\n"
                    f"  failure:       {msg}\n"
                )

            sensors.append(failure_alerter)

        return dg.Definitions(
            jobs=[pipeline_job],
            schedules=schedules,
            sensors=sensors,
        )


def _build_market_ops(
    *,
    pipeline_name: str,
    market: str,
    selector: str,
    var_name: str,
    account_id: int,
    ci_job_id: int,
    api_retry: dg.RetryPolicy,
    poll_interval: int,
    poll_timeout: int,
) -> tuple[dg.OpDefinition, dg.OpDefinition]:
    """Returns (submit_op, poll_op) for one market — closure captures market-specific config."""

    safe_market = _safe_op_segment(market)
    submit_name = f"submit_dbt_ci__{pipeline_name}__{safe_market}"
    poll_name = f"poll_dbt_ci__{pipeline_name}__{safe_market}"

    @dg.op(
        name=submit_name,
        retry_policy=api_retry,
        description=(
            f"Trigger dbt Cloud CI job {ci_job_id} for market `{market}` "
            f"with selector `{selector}`. Returns the new dbt Cloud run_id."
        ),
        tags={"kind": "dbt_cloud", "market": market},
        required_resource_keys={"dbt_cloud"},
    )
    def submit_op(context: dg.OpExecutionContext) -> int:
        client: "DbtCloudResource" = context.resources.dbt_cloud
        steps_override = [
            f"dbt build --selector {selector} --vars '{{\"{var_name}\": \"{market}\"}}'"
        ]
        cause = f"Dagster {pipeline_name} ({market})"
        run_id = client.trigger_ci_run(
            account_id=account_id,
            job_id=ci_job_id,
            cause=cause,
            steps_override=steps_override,
        )
        context.log.info(
            f"Triggered dbt Cloud CI job {ci_job_id} for market={market}, "
            f"selector={selector} -> run_id={run_id}"
        )
        return run_id

    @dg.op(
        name=poll_name,
        description=(
            f"Polls the dbt Cloud run for market `{market}` until it reaches "
            f"a terminal status (success / error / cancelled)."
        ),
        tags={"kind": "dbt_cloud", "market": market},
        required_resource_keys={"dbt_cloud"},
    )
    def poll_op(context: dg.OpExecutionContext, run_id: int) -> None:
        client: "DbtCloudResource" = context.resources.dbt_cloud
        deadline = time.time() + poll_timeout
        last_status = None
        while time.time() < deadline:
            status, payload = client.get_run_status(
                account_id=account_id, run_id=run_id
            )
            if status != last_status:
                context.log.info(
                    f"market={market} run_id={run_id} status={status} "
                    f"({payload.get('status_humanized')})"
                )
                last_status = status
            if client.is_terminal(status):
                if status != "success":
                    raise dg.Failure(
                        description=(
                            f"dbt Cloud run {run_id} for market `{market}` "
                            f"ended with status `{status}`."
                        ),
                        metadata={
                            "market": dg.MetadataValue.text(market),
                            "run_id": dg.MetadataValue.int(run_id),
                            "status": dg.MetadataValue.text(status),
                            "status_message": dg.MetadataValue.text(
                                str(payload.get("status_message", ""))
                            ),
                        },
                    )
                return
            time.sleep(poll_interval)
        raise dg.Failure(
            description=(
                f"dbt Cloud run {run_id} for market `{market}` did not reach "
                f"a terminal status within {poll_timeout}s."
            ),
            metadata={
                "market": dg.MetadataValue.text(market),
                "run_id": dg.MetadataValue.int(run_id),
                "last_status": dg.MetadataValue.text(str(last_status)),
            },
        )

    return submit_op, poll_op


def _safe_op_segment(value: str) -> str:
    """Op names allow [a-zA-Z0-9_]; market codes might contain hyphens or dots."""
    return "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in value)
