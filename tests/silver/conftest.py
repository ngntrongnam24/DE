"""Fixture riêng cho test tầng Silver (fixture `spark` ở tests/conftest.py, tiện ích ở tests/testkit.py)."""

import pytest

from testkit import build_bronze_df


@pytest.fixture
def bronze_df(spark, tmp_path):
    """bronze_df("customers", rows, source_system="oracle", ingested_at="2026-11-01T00:00:00", batch="b1")"""
    return lambda *args, **kwargs: build_bronze_df(spark, tmp_path, *args, **kwargs)
