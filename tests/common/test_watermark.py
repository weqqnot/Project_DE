"""Unit test cho common.watermark.build_incremental_predicate."""

from datetime import datetime

import pytest

from common.watermark import build_incremental_predicate


def test_incremental_predicate_none_on_first_load():
    assert build_incremental_predicate("updated_at", None) is None


def test_incremental_predicate_uses_gte_without_lookback():
    ts = datetime(2026, 12, 1, 10, 0, 0, 123456)
    assert build_incremental_predicate("updated_at", ts) == (
        "\"updated_at\" >= TO_TIMESTAMP('2026-12-01 10:00:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF6')"
    )


def test_incremental_predicate_applies_lookback_seconds():
    ts = datetime(2026, 12, 1, 10, 0, 30, 500000)
    assert build_incremental_predicate("updated_at", ts, lookback_seconds=60) == (
        "\"updated_at\" >= TO_TIMESTAMP('2026-12-01 09:59:30.500000', 'YYYY-MM-DD HH24:MI:SS.FF6')"
    )


def test_incremental_predicate_rejects_negative_lookback():
    with pytest.raises(ValueError):
        build_incremental_predicate("updated_at", datetime(2026, 12, 1, 10, 0, 0), lookback_seconds=-1)
