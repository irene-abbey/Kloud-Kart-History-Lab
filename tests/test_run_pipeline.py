"""The runner: choosing stages with --from-stage and --to-stage, and what a kill, Ctrl+C or a stop
after Spark has gone leaves behind (the lock released, the stop recorded)."""

import pytest
import run_pipeline

RUN = run_pipeline.RunContext("20261219T000000Z", "history", None)


def test_no_options_run_every_stage():
    assert run_pipeline.stage_range(None, None) == (0, len(run_pipeline.STAGES) - 1)


def test_to_stage_stops_after_the_named_stage_and_runs_none_after_it():
    first, last = run_pipeline.stage_range(None, "load_events")
    chosen = run_pipeline.STAGE_NAMES[first : last + 1]
    assert chosen[0] == run_pipeline.STAGE_NAMES[0] and chosen[-1] == "load_events"
    assert "reconcile" not in chosen


def test_a_plain_kill_during_a_run_still_releases_the_lock(tmp_path, monkeypatch):
    import settings
    import tables

    lock = tmp_path / "pipeline.lock"
    monkeypatch.setattr(settings, "RUN_LOCK", str(lock))
    monkeypatch.setattr(settings, "NAMESPACE", settings.HISTORY_NAMESPACE)
    monkeypatch.setattr(tables, "ensure_tables", lambda spark: None)

    def killed_mid_run(*args):
        assert lock.exists()  # the run holds the lock while its stages run
        run_pipeline.stop_on_sigterm(15, None)  # what a plain pkill (SIGTERM) does

    monkeypatch.setattr(run_pipeline, "run_stages", killed_mid_run)
    with pytest.raises(SystemExit):
        run_pipeline.run(None, "history")
    assert not lock.exists()


def test_from_stage_after_to_stage_is_refused():
    with pytest.raises(ValueError, match="comes after"):
        run_pipeline.stage_range("reconcile", "load_events")


def test_a_kill_inside_a_stage_is_written_to_the_run_log_as_stopped(monkeypatch):
    logged = []
    monkeypatch.setattr(run_pipeline, "log_stage", lambda *args, **kwargs: logged.append((args[3], kwargs["status"])))

    def killed(*args):
        run_pipeline.stop_on_sigterm(15, None)

    monkeypatch.setattr(run_pipeline, "STAGES", [("only_stage", killed, "full")])
    monkeypatch.setattr(run_pipeline, "STAGE_NAMES", ["only_stage"])
    with pytest.raises(SystemExit):
        run_pipeline.run_stages(None, RUN, 0, 0)
    assert logged == [("only_stage", "stopped (killed)")]


def test_a_failed_stage_marks_the_later_stages_not_run_and_prints_the_restart(monkeypatch, capsys):
    logged = []

    def log_stage(spark, ctx, stage_no, stage, **row):
        logged.append((ctx.run_id, stage, row["status"]))  # reads the run's context, as the real one does

    monkeypatch.setattr(run_pipeline, "log_stage", log_stage)

    def fails(*args):
        raise ValueError("counts do not add up")

    monkeypatch.setattr(run_pipeline, "STAGES", [("first", fails, "full"), ("second", fails, "full")])
    monkeypatch.setattr(run_pipeline, "STAGE_NAMES", ["first", "second"])
    assert run_pipeline.run_stages(None, RUN, 0, 1) is False
    assert logged == [(RUN.run_id, "first", "failed"), (RUN.run_id, "second", "not run (earlier stage failed)")]
    assert "--from-stage first" in capsys.readouterr().out


def test_a_stop_after_spark_has_gone_is_written_to_the_stopped_runs_file(tmp_path, monkeypatch):
    import settings

    stopped_file = tmp_path / "stopped_runs.log"
    monkeypatch.setattr(settings, "STOPPED_RUNS_FILE", str(stopped_file))

    def spark_gone(*args, **kwargs):
        raise RuntimeError("Spark has stopped")

    def ctrl_c(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(run_pipeline, "log_stage", spark_gone)
    monkeypatch.setattr(run_pipeline, "STAGES", [("only_stage", ctrl_c, "full")])
    monkeypatch.setattr(run_pipeline, "STAGE_NAMES", ["only_stage"])
    with pytest.raises(KeyboardInterrupt):
        run_pipeline.run_stages(None, RUN, 0, 0)
    line = stopped_file.read_text()
    assert "run 20261219T000000Z" in line and "stopped (Ctrl+C) in only_stage" in line


def test_a_stop_is_still_raised_when_the_stopped_runs_file_cannot_be_written(tmp_path, monkeypatch, capsys):
    import settings

    monkeypatch.setattr(settings, "STOPPED_RUNS_FILE", str(tmp_path / "no_such_folder" / "stopped_runs.log"))

    def spark_gone(*args, **kwargs):
        raise RuntimeError("Spark has stopped")

    def ctrl_c(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(run_pipeline, "log_stage", spark_gone)
    monkeypatch.setattr(run_pipeline, "STAGES", [("only_stage", ctrl_c, "full")])
    monkeypatch.setattr(run_pipeline, "STAGE_NAMES", ["only_stage"])
    with pytest.raises(KeyboardInterrupt):
        run_pipeline.run_stages(None, RUN, 0, 0)
    assert "stopped (Ctrl+C) in only_stage" in capsys.readouterr().out


def test_a_failure_after_spark_has_died_is_written_to_the_stopped_runs_file(tmp_path, monkeypatch):
    import settings

    stopped_file = tmp_path / "stopped_runs.log"
    monkeypatch.setattr(settings, "STOPPED_RUNS_FILE", str(stopped_file))

    def spark_gone(*args, **kwargs):
        raise RuntimeError("Spark has stopped")

    def out_of_memory(*args):
        raise RuntimeError("Python worker exited unexpectedly")

    monkeypatch.setattr(run_pipeline, "log_stage", spark_gone)
    monkeypatch.setattr(run_pipeline, "STAGES", [("only_stage", out_of_memory, "full"), ("next", None, "full")])
    monkeypatch.setattr(run_pipeline, "STAGE_NAMES", ["only_stage", "next"])
    assert run_pipeline.run_stages(None, RUN, 0, 1) is False
    assert "failed in only_stage" in stopped_file.read_text()
