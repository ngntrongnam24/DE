"""Fixture dùng chung cho mọi test pytest (tests/silver, tests/gold). Tiện ích xem tests/testkit.py."""

import pytest

from testkit import build_spark_session


@pytest.fixture(scope="session")
def spark():
    session = build_spark_session()
    yield session
    session.stop()
