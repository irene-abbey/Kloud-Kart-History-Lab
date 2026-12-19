"""One writer at a time: the run lock refuses a second run, and a tool that holds it keeps runs out."""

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


def test_a_run_cannot_start_while_a_tool_holds_the_lake(lock):
    settings.acquire_run_lock("remove_orphan_files --delete on events")
    with pytest.raises(settings.RunInProgressError, match="remove_orphan_files"):
        settings.acquire_run_lock("run B")


def test_releasing_a_missing_lock_is_harmless(lock):
    settings.release_run_lock()
    assert not lock.exists()
