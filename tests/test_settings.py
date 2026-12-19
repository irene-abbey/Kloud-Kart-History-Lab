"""Months, datasets and namespaces are checked before any job touches a table."""

import pytest
import settings


def test_a_month_inside_the_history_is_accepted():
    assert settings.check_month("2025-11") == "2025-11"


@pytest.mark.parametrize("month", ["2025-13", "25-11", "2024-09", "2026-10"])
def test_a_wrong_or_outside_month_is_refused(month):
    with pytest.raises(ValueError):
        settings.check_month(month)


def test_the_dev_copy_cannot_write_to_the_history_tables(monkeypatch):
    # The check reads settings.NAMESPACE, so the test pins it to the history namespace
    # rather than depending on whether KK_NAMESPACE is set in the shell running the tests.
    monkeypatch.setattr(settings, "NAMESPACE", settings.HISTORY_NAMESPACE)
    with pytest.raises(ValueError, match="KK_NAMESPACE"):
        settings.source_path("dev")
    assert settings.source_path("history").endswith("/history")
