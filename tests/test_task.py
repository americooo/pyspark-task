import sys, os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))


import pytest
from pyspark.sql import SparkSession
from task import get_product_category_pairs


@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder.master("local[*]").appName("PySparkTest").getOrCreate()
    yield spark
    spark.stop()

def test_pairs_and_no_category(spark):
    pairs, no_category = get_product_category_pairs(spark)

    # Collect results
    pairs_data = pairs.collect()
    no_cat_data = [row.product_name for row in no_category.collect()]

    # Check pairs contain Apple – Fruits
    assert ("Apple", "Fruits") in [(row.product_name, row.category_name) for row in pairs_data]

    # Check product without category is Table
    assert "Table" in no_cat_data
