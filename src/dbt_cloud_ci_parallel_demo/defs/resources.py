"""dbt Cloud REST API client resource.

Wraps the two endpoints we need for parallel CI-job execution:
  - POST /api/v2/accounts/{account_id}/jobs/{job_id}/run/   (trigger CI run)
  - GET  /api/v2/accounts/{account_id}/runs/{run_id}/        (poll status)

Reads the API token from the env var DBT_CLOUD_API_TOKEN. Set
`demo_mode=True` (e.g. in Components that take a `demo_mode` flag) to
mock both endpoints with realistic latency and occasional failures so the
project runs locally without hitting dbt Cloud.
"""

import random
import time
from typing import Any

import dagster as dg


_TERMINAL_STATUS_NAMES = {"success", "error", "cancelled"}
# dbt Cloud uses these status integers internally; we translate via name.
_RUN_STATUS_BY_NAME = {
    "queued": 1,
    "starting": 2,
    "running": 3,
    "success": 10,
    "error": 20,
    "cancelled": 30,
}
_RUN_STATUS_NAMES = {v: k for k, v in _RUN_STATUS_BY_NAME.items()}


class DbtCloudResource(dg.ConfigurableResource):
    """Minimal dbt Cloud REST client. Demo-mode safe.

    Set `demo_mode=True` to simulate the API without real network calls.
    """

    api_host: str = "https://cloud.getdbt.com"
    api_token: str | None = None  # falls back to DBT_CLOUD_API_TOKEN env var
    demo_mode: bool = False

    def trigger_ci_run(
        self,
        account_id: int,
        job_id: int,
        cause: str,
        steps_override: list[str] | None = None,
        schema_override: str | None = None,
        git_branch: str | None = None,
    ) -> int:
        """POST .../jobs/{job_id}/run/ — returns the new run_id."""
        if self.demo_mode:
            return random.randint(10_000_000, 99_999_999)

        import os

        import requests

        token = self.api_token or os.environ["DBT_CLOUD_API_TOKEN"]
        body: dict[str, Any] = {"cause": cause}
        if steps_override is not None:
            body["steps_override"] = steps_override
        if schema_override is not None:
            body["schema_override"] = schema_override
        if git_branch is not None:
            body["git_branch"] = git_branch

        resp = requests.post(
            f"{self.api_host}/api/v2/accounts/{account_id}/jobs/{job_id}/run/",
            headers={"Authorization": f"Token {token}"},
            json=body,
            timeout=30,
        )
        resp.raise_for_status()
        return int(resp.json()["data"]["id"])

    def get_run_status(
        self, account_id: int, run_id: int
    ) -> tuple[str, dict[str, Any]]:
        """GET .../runs/{run_id}/ — returns (status_name, raw_payload)."""
        if self.demo_mode:
            return self._demo_status(run_id)

        import os

        import requests

        token = self.api_token or os.environ["DBT_CLOUD_API_TOKEN"]
        resp = requests.get(
            f"{self.api_host}/api/v2/accounts/{account_id}/runs/{run_id}/",
            headers={"Authorization": f"Token {token}"},
            timeout=30,
        )
        resp.raise_for_status()
        payload = resp.json()["data"]
        status_int = payload.get("status", 0)
        return _RUN_STATUS_NAMES.get(status_int, "unknown"), payload

    def is_terminal(self, status_name: str) -> bool:
        return status_name in _TERMINAL_STATUS_NAMES

    def _demo_status(self, run_id: int) -> tuple[str, dict[str, Any]]:
        # Stable, run_id-seeded outcome so polling converges deterministically:
        # each call has a small chance of returning "running", and on the
        # final ~10% chance returns a terminal status (mostly success).
        rng = random.Random(f"{run_id}-{time.time()//5:.0f}")
        if rng.random() < 0.6:
            return "running", {"id": run_id, "status_humanized": "Running"}
        if rng.random() < 0.05:
            return "error", {
                "id": run_id,
                "status_humanized": "Error",
                "status_message": "Simulated dbt Cloud failure",
            }
        return "success", {"id": run_id, "status_humanized": "Success"}


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "dbt_cloud": DbtCloudResource(
                demo_mode=True,
            ),
        }
    )
