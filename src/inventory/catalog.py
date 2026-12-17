"""Spark-native synthetic dimensions and a bounded policy population."""

from pyspark.sql import functions as F

from inventory.profiles import PROFILES


def key(prefix, number):
    return F.concat(F.lit(prefix), number.cast("string"))


def site(index):
    return F.substring(F.lit("ABCDEFGH"), index.cast("int") + 1, 1)


def dimensions(spark, name="tiny"):
    profile = PROFILES[name]
    categories = min(8, profile.products)
    suppliers = min(12, profile.products)
    i = F.col("id")
    countries = F.array(*map(F.lit, ("IN", "GB", "DE", "CA", "SG", "AU", "JP", "US")))
    category_names = F.array(*map(F.lit, (
        "Kitchen", "Storage", "Stationery", "Electronics",
        "Garden", "Lighting", "Textiles", "Tools",
    )))
    category = spark.range(categories).select(
        key("C-", i + 1).alias("category_id"),
        category_names[i.cast("int")].alias("category_name"),
    )
    supplier = spark.range(suppliers).select(
        key("S-", i + 1).alias("supplier_id"),
        key("Supplier ", i + 1).alias("supplier_name"),
        countries[(i % 8).cast("int")].alias("country"),
    )
    product = spark.range(profile.products).select(
        key("SKU-", i + 1).alias("sku"),
        key("Item ", i + 1).alias("product_name"),
        key("C-", i % categories + 1).alias("category_id"),
        key("S-", i % suppliers + 1).alias("supplier_id"),
    )
    warehouse = spark.range(profile.sites).select(
        site(i).alias("warehouse_id"),
        countries[i.cast("int")].alias("country"),
        F.when(i % 3 == 1, "distribution_centre").otherwise("warehouse")
        .alias("facility_type"),
    )
    # Deliberately stock every product at each site. Keep this grid bounded.
    eligible = product.select("sku").crossJoin(warehouse.select("warehouse_id"))
    point = (F.lit(3) if name == "tiny" else
             3 + F.pmod(F.xxhash64("sku", "warehouse_id"), F.lit(18)))
    policy = (eligible.withColumn("reorder_point", point.cast("int"))
              .withColumn("target_stock", F.col("reorder_point") + 5)
              .withColumn("max_stock", F.col("target_stock") + 4))
    return {"categories": category, "suppliers": supplier, "products": product,
            "warehouses": warehouse, "policies": policy}
