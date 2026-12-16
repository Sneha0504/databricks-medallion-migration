"""Shared pytest setup for the test suite.

Creating a SparkSession is slow, and creating several in one run tends to clash,
so we build ONE local Delta-enabled session for the whole test session and share
it through the `spark` fixture. We just reuse src.spark_session.get_spark, which
already configures Delta, UTC and local[*].
"""

import pytest

from src.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    """One shared local SparkSession (Delta enabled) for all tests."""
    session = get_spark("tests")
    yield session
    session.stop()
