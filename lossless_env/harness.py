"""The default harness: a plain model-and-tools loop (verifiers' `null` harness).

No shell, no file system: the agent acts on the pipeline only through the MCP tools.
A shell harness would give it the host, where the verifier's source lives.

One fix to the upstream program (found on verifiers 0.3.1, still there in 0.5.2): its
inline script asks for an unpinned `openai`, and every openai 3.x builds on `httpx2`,
which rejects the `httpx.Timeout` the program passes, so the harness dies before its
first model call. The program's own text is used with `openai` pinned below 3. If the
program can't be found, or its dependency line has changed, import fails loudly
instead of the fix silently doing nothing.
"""

import re

from verifiers.v1.harnesses.null import NullHarness, NullHarnessConfig
from verifiers.v1.harnesses.null import harness as _null

PIN = '"openai>=1.60,<3"'
_DEPENDENCIES = re.compile(r'^(# dependencies = \[.*?)"openai"(.*\])$', re.MULTILINE)

# Where the program text lives: 0.3.x keeps it in the null harness module, 0.5.x in a
# shared launcher that the null harness imports by name. Patch every copy that is used.
_HOMES = [(_null, "PROGRAM_SOURCE"), (_null, "CHAT_PROGRAM_SOURCE")]
try:
    from verifiers.v1.harnesses.utils import launch as _launch

    _HOMES.append((_launch, "CHAT_PROGRAM_SOURCE"))
except ImportError:
    pass


def _pinned(source: str) -> str:
    if PIN in source:
        return source
    out, n = _DEPENDENCIES.subn(rf"\1{PIN}\2", source, count=1)
    if n != 1:
        raise ImportError("verifiers' chat program changed; re-check the openai pin in lossless_env/harness.py")
    return out


_patched = 0
for _module, _name in _HOMES:
    if isinstance(getattr(_module, _name, None), str):
        setattr(_module, _name, _pinned(getattr(_module, _name)))
        _patched += 1
if not _patched:
    raise ImportError("verifiers' null harness program not found; re-check lossless_env/harness.py")


def program_source() -> str:
    """The program the null harness will run, as patched (for tests)."""
    return next(getattr(m, n) for m, n in _HOMES if isinstance(getattr(m, n, None), str))


class LosslessHarnessConfig(NullHarnessConfig):
    pass


class LosslessHarness(NullHarness):
    pass
