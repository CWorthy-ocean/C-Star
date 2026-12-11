"""A minimal blueprint runner that idles until it is told to stop.

The runner is started in a subprocess by `test_runner_outcome` to confirm that a
real SIGTERM leaves a record saying `cancelled`. Run it as
`python -m cstar.tests.unit_tests.entrypoint.signal_runner <blueprint> <marker>`.
"""

import asyncio
import logging
import sys
from pathlib import Path

from cstar.applications.core import RunnerRequest, RunnerResult
from cstar.applications.hello_world import HelloWorldBlueprint
from cstar.entrypoint.config import ServiceConfiguration
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.handler import ExecutionStatus


class IdleRunner(BlueprintRunner[HelloWorldBlueprint]):
    """Reports it is running, then waits for the stop request."""

    def __init__(self, blueprint: Path, marker: Path) -> None:
        super().__init__(
            RunnerRequest(str(blueprint), HelloWorldBlueprint),
            ServiceConfiguration(
                as_service=False,
                loop_delay=0,
                health_check_frequency=None,
                log_level=logging.INFO,
                health_check_log_threshold=10,
                name="idle_runner",
            ),
        )
        self._marker = marker

    async def run(self) -> RunnerResult[HelloWorldBlueprint]:
        self.add_state(ExecutionStatus.RUNNING)
        self._marker.write_text("running")
        while not self._stop_event.is_set():
            await asyncio.sleep(0.05)
        # an interrupted model exits non-zero, which its runner reports as a failure
        self.add_state(ExecutionStatus.FAILED, ["interrupted"])
        return self.result


if __name__ == "__main__":
    runner = IdleRunner(Path(sys.argv[1]), Path(sys.argv[2]))
    asyncio.run(runner.execute())
    sys.exit(0 if runner.outcome == ExecutionStatus.COMPLETED else 1)
