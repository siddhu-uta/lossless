"""Lossless as a verifiers v1 environment (SPEC §11, build step 8).

`uv run eval lossless-env --model <id>` runs the 12 tasks; `uv run validate lossless-env`
checks that the reference fix earns 1.0 on each, with no model.
"""

from lossless_env.harness import LosslessHarness
from lossless_env.taskset import LosslessTaskset

__all__ = ["LosslessTaskset", "LosslessHarness"]
