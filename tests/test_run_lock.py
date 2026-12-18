"""One run at a time: the run lock refuses a second run, and the tools refuse to change tables during a run."""

import pytest
import settings


@pytest.fixture
def lock(tmp_path, monkeypatch):
    path = tmp_path / "pipeline.lock"
    monkeypatch.setattr(settings, "RUN_LOCK", str(path))
    return path


def test_a_second_run_is_refused_until_the_first_releases(lock):
    settings.acquire_run_lock("run A")
    with pytest.raises(settings.RunInProgressError, match="run A"):
        settings.acquire_run_lock("run B")
    settings.release_run_lock()
    settings.acquire_run_lock("run B")
    assert lock.read_text() == "run B"


def test_tools_refuse_while_a_run_holds_the_lake(lock):
    settings.refuse_if_run_in_progress()  # no lock: allowed
    settings.acquire_run_lock("run A")
    with pytest.raises(settings.RunInProgressError):
        settings.refuse_if_run_in_progress()


def test_releasing_a_missing_lock_is_harmless(lock):
    settings.release_run_lock()
    assert not lock.exists()
