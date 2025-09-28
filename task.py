from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def get_product_category_pairs(spark):
    """
    Returns DataFrame with:
    1) All product-category pairs
    2) Products without categories
    """

    # Example data
    products = spark.createDataFrame(
        [
            (1, "Apple"),
            (2, "Banana"),
            (3, "Laptop"),
            (4, "Table"),
        ],
        ["product_id", "product_name"]
    )

    categories = spark.createDataFrame(
        [
            (1, "Fruits"),
            (2, "Electronics"),
        ],
        ["category_id", "category_name"]
    )

    product_categories = spark.createDataFrame(
        [
            (1, 1),  # Apple → Fruits
            (2, 1),  # Banana → Fruits
            (3, 2),  # Laptop → Electronics
        ],
        ["product_id", "category_id"]
    )

    # Join products with categories
    joined = products.join(
        product_categories,
        on="product_id",
        how="left"
    ).join(
        categories,
        on="category_id",
        how="left"
    )

    # Select pairs Product – Category
    pairs = joined.select("product_name", "category_name")

    # Products without categories
    no_category = pairs.filter(col("category_name").isNull()) \
                       .select("product_name")

    return pairs, no_category


if __name__ == "__main__":
    spark = SparkSession.builder.appName("PySparkTask").getOrCreate()

    pairs, no_category = get_product_category_pairs(spark)

    print("📌 Product – Category pairs:")
    pairs.show()

    print("📌 Products without categories:")
    no_category.show()

    spark.stop()