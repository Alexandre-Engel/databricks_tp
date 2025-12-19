# sales_pipeline/tests/conftest.py

import pytest
import copy
from pyspark.sql import SparkSession
from sales_pipeline.utils.config_loader import load_config


@pytest.fixture(scope="session")
def spark():
    """
    SparkSession Databricks existante (serverless-compatible)
    """
    return SparkSession.getActiveSession()


@pytest.fixture
def config():
    """
    Configuration chargée depuis config.yaml
    Copiée pour éviter toute mutation entre tests
    """
    return copy.deepcopy(load_config())
