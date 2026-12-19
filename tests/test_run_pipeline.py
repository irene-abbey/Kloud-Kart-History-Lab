"""--from-stage and --to-stage choose a slice of STAGES, in order."""

import pytest
import run_pipeline


def test_no_options_run_every_stage():
    assert run_pipeline.stage_range(None, None) == (0, len(run_pipeline.STAGES) - 1)


def test_to_stage_load_events_is_the_curated_rebuild_without_the_checks():
    first, last = run_pipeline.stage_range(None, "load_events")
    assert run_pipeline.STAGE_NAMES[first : last + 1] == [
        "load_reference",
        "load_order_lines",
        "apply_corrections",
        "load_events",
    ]


def test_from_stage_after_to_stage_is_refused():
    with pytest.raises(ValueError, match="comes after"):
        run_pipeline.stage_range("reconcile", "load_events")
