from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("IcebergLakehouse")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
         .config("spark.sql.catalog.glue_catalog.warehouse", "s3://lakehouse-warehouse/")
         .getOrCreate())

spark.sql("""
MERGE INTO glue_catalog.db.customer_orders t
USING new_orders s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.status = s.status, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT *
""")

# Time travel: SELECT * FROM glue_catalog.db.customer_orders FOR TIMESTAMP AS OF '2026-12-01 00:00:00'
