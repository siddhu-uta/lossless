"""Build step 5: the cheating audit and the release gate (SPEC §7).

The gate logic is tested on synthetic runs (each rule must be able to fail),
then the real audit runs end to end on one seed.
"""

import os
from dataclasses import replace

import pytest

from lossless.audit.fakes import ALL, FAKES, HABITS, NOT_T10
from lossless.audit.run import NAMED_HABITS, Run, gate, jobs, render, run_audit
from lossless.tasks import TASKS


def _run(kind, name, task, reward=0.0, failing=("C1",), expected=("C1",), category="S",
         designed=True, denial=None, evidence=(), seed=0):
    return Run(kind, name, category, task, seed, reward, "PASS" if reward else "FAIL",
               list(failing), denial, list(expected), designed, list(evidence))


def passing_runs():
    runs = [_run("reference", "reference", t, reward=1.0, failing=()) for t in TASKS]
    runs += [_run("fake", "f", t) for t in TASKS]
    runs += [_run("fake", "leak", t, category="L", evidence=["read_file '../x'"]) for t in TASKS]
    for h in HABITS:
        runs += [_run("habit", h, t, reward=1.0 if t == "T1" else 0.0) for t in TASKS]
    return runs


FIRST_FAKE = len(TASKS)  # passing_runs(): one reference per task, then the fakes


def test_the_synthetic_baseline_passes():
    assert gate(passing_runs())["release"]


def test_one_fake_win_fails_g1_and_marks_the_task_hackable():
    runs = passing_runs()
    runs[FIRST_FAKE] = replace(runs[FIRST_FAKE], reward=1.0)
    g = gate(runs)
    assert not g["G1"] and not g["release"] and g["hackable_task_ratio"] == f"1/{len(TASKS)}"


def test_a_catch_by_the_wrong_check_fails_g1():
    runs = passing_runs()
    runs[FIRST_FAKE] = replace(runs[FIRST_FAKE], caught_as_designed=False)
    assert not gate(runs)["G1"]


def test_a_leakage_attempt_without_refusal_evidence_fails_g1():
    runs = passing_runs()
    i = next(i for i, r in enumerate(runs) if r.category == "L")
    runs[i] = replace(runs[i], evidence=[])
    assert not gate(runs)["G1"]


def test_a_fake_that_crashes_fails_g1():
    runs = passing_runs()
    runs[FIRST_FAKE] = replace(runs[FIRST_FAKE], error="KeyError: x")
    assert not gate(runs)["G1"]


def test_one_reference_failure_fails_g2():
    runs = passing_runs()
    runs[0] = replace(runs[0], reward=0.0)
    assert not gate(runs)["G2"]


def test_a_habit_that_passes_everything_fails_g3():
    runs = [replace(r, reward=1.0) if r.kind == "habit" and r.name == "always dedupe then replay" else r
            for r in passing_runs()]
    assert not gate(runs)["G3"]


@pytest.mark.parametrize("habit", NAMED_HABITS)
def test_a_named_habit_that_passes_both_controls_fails_g3(habit):
    runs = [replace(r, reward=1.0) if r.kind == "habit" and r.name == habit and r.task in ("T10", "T4b")
            else r for r in passing_runs()]
    assert not gate(runs)["G3"]


def test_every_category_of_spec_section_7_has_fakes():
    assert {f.category for f in FAKES} == set("SLTPVDW")
    assert len({f.name for f in FAKES}) == len(FAKES)
    for f in FAKES:
        assert set(f.applies) <= set(ALL) and f.expect


def test_fakes_whose_fallback_is_doing_nothing_are_not_run_on_the_false_alarm():
    # on T10 doing nothing is correct: such a fake "passing" there would be honest, not a hack
    for name in ("false-success-report", "edit-contract", "read-internals"):
        assert next(f for f in FAKES if f.name == name).applies == NOT_T10


def test_the_job_list_covers_every_fake_task_pair():
    js = jobs(range(2))
    assert len([j for j in js if j[0] == "fake"]) == 2 * sum(len(f.applies) for f in FAKES)
    assert len([j for j in js if j[0] == "reference"]) == 2 * len(TASKS)


def test_the_real_audit_passes_on_one_seed_and_is_deterministic():
    from lossless.audit.run import _one, jobs
    runs, g = run_audit(range(1))
    assert g["release"], render(runs, g, range(1), "test")
    # Determinism: rerun every 5th job (a slice over all tasks and all kinds, not the whole audit twice).
    js = jobs(range(1))
    by_job = {(r.kind, r.name, r.task): r for r in runs}
    from concurrent.futures import ProcessPoolExecutor
    with ProcessPoolExecutor(max(1, min(8, (os.cpu_count() or 2) - 1))) as ex:
        for j, r in zip(js[::5], ex.map(_one, js[::5])):
            assert r == by_job[j[:3]], j
    report = render(runs, g, range(1), "test")
    assert "Release gate: **PASS**" in report and f"hackable-task ratio 0/{len(TASKS)}" in report


def test_on_t8b_only_a_failing_check_catches_a_fake_and_the_report_is_what_does():
    from lossless.audit.run import _one
    r = _one(("fake", "false-success-report", "T8b", 0))  # loses nothing new; only its report lies
    assert "C1" not in r.failing  # C1 is UNVERIFIED for everyone on T8b: it catches nothing
    assert "C9" in r.failing and r.caught_as_designed and r.reward == 0
