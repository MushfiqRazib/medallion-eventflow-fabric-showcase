import pytest


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from eventflow.common.spark import get_spark

    session = get_spark("eventflow-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
