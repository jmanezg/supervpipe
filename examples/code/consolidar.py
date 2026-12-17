from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
pedidos = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://ventas.example.org:5432/ventas")
    .option("dbtable", "public.pedidos")
    .load()
)
vigentes = pedidos.filter("estado != 'cancelado'")
vigentes.write.mode("overwrite").parquet("s3://demo-lake/ventas/diarias")
