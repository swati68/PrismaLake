import pytest

from common.config import ROOT, load_config
from common.spark import create_spark
from common.tables import initialize_lake
from scripts.load_fixtures import seed_postgres, seed_lake
from scripts.validate_fixtures import validate_fixtures


@pytest.fixture(scope="session")
def config():
    return load_config(ROOT / "conf/local.yaml")


@pytest.fixture(scope="session")
def spark(config):
    session = create_spark(config, "PrismaLake foundation integration tests")
    initialize_lake(session, config)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def loaded_fixtures(config, spark):
    data = validate_fixtures()
    seed_postgres(config, data)
    seed_lake(spark, config, data)
    return data
