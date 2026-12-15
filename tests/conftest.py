import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

BRONZE_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
]


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("retail-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def make_bronze(spark):
    """Build a Bronze-like DataFrame (all columns are strings, as in the CSV)."""
    schema = StructType([StructField(name, StringType(), True) for name in BRONZE_COLUMNS])

    def _make(rows):
        return spark.createDataFrame(rows, schema)

    return _make


def row(invoice, quantity, price, date="2009-12-01 10:00:00", country="United Kingdom",
        stock="85048", description="item", customer="13085"):
    """One raw invoice line, in Bronze column order."""
    return (invoice, stock, description, quantity, date, price, customer, country)
