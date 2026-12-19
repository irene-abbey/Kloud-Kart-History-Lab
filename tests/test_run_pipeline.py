"""--from-stage and --to-stage choose a slice of STAGES, in order."""

import pytest
import run_pipeline


def test_no_options_run_every_stage():
    assert run_pipeline.stage_range(None, None) == (0, len(run_pipeline.STAGES) - 1)


def test_to_stage_stops_after_the_named_stage_and_runs_none_after_it():
    first, last = run_pipeline.stage_range(None, "load_events")
    chosen = run_pipeline.STAGE_NAMES[first : last + 1]
    assert chosen[0] == run_pipeline.STAGE_NAMES[0] and chosen[-1] == "load_events"
    assert "reconcile" not in chosen


def test_a_plain_kill_becomes_a_normal_exit_so_the_lock_is_released():
    with pytest.raises(SystemExit):
        run_pipeline.stop_on_sigterm(15, None)


def test_from_stage_after_to_stage_is_refused():
    with pytest.raises(ValueError, match="comes after"):
        run_pipeline.stage_range("reconcile", "load_events")
