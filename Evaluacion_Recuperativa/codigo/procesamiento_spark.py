# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, round, trim, lower, abs

spark = SparkSession.builder \
    .appName("Evaluacion Recuperativa Caso B") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "8")

# B2: Lectura desde HDFS
ruta = "hdfs://namenode:8020/user/root/evaluacion_recuperativa/aeronaves.jsonl"
df = spark.read.json(ruta)

print("=== LECTURA DESDE HDFS ===")
print("Ruta: {}".format(ruta))
df.printSchema()

df = df.select("hex", "flight", "alt_baro", "gs", "lat", "lon", "now")

df.show(10, False)
print("Total de registros: {}".format(df.count()))

# B3: Preparacion de datos
df = df.withColumn("flight", trim(col("flight")))
df = df.withColumn("altitud_pies", col("alt_baro").cast("double"))
df = df.withColumn("velocidad_nudos", col("gs").cast("double"))

valida = col("altitud_pies").isNotNull() & \
         (abs(col("altitud_pies")) < float("inf"))

df = df.withColumn(
    "rango_altitud",
    when(lower(trim(col("alt_baro").cast("string"))) == "ground", "en tierra")
    .when(valida & (col("altitud_pies") < 10000), "baja")
    .when(valida & (col("altitud_pies") < 25000), "media")
    .when(valida & (col("altitud_pies") >= 25000), "alta")
)

print("=== DATOS PREPARADOS ===")
df.select("hex", "flight", "altitud_pies",
          "velocidad_nudos", "rango_altitud").show(10, False)

print("Altitudes invalidas o ausentes: {}".format(
    df.filter(col("rango_altitud").isNull()).count()))

# B4: Indicador I1
rangos = spark.createDataFrame(
    [("en tierra", 0), ("baja", 1), ("media", 2), ("alta", 3)],
    ["rango_altitud", "orden"]
)

conteo = df.filter(col("rango_altitud").isNotNull()) \
    .groupBy("rango_altitud").count() \
    .withColumnRenamed("count", "cantidad_observaciones")

i1 = rangos.join(conteo, "rango_altitud", "left") \
    .fillna(0, subset=["cantidad_observaciones"]) \
    .orderBy("orden").drop("orden")

print("=== I1: OBSERVACIONES POR RANGO DE ALTITUD ===")
i1.show(20, False)

# B5: Indicador I2
i2 = df.filter(
    col("rango_altitud").isin("baja", "media", "alta") &
    (col("velocidad_nudos") >= 0) &
    (col("velocidad_nudos") < float("inf"))
).groupBy("rango_altitud").agg(
    round(avg("velocidad_nudos"), 2).alias("velocidad_promedio_nudos")
)

print("=== I2: VELOCIDAD PROMEDIO POR RANGO ===")
i2.show(20, False)

# Exportacion de resultados
i1.coalesce(1).write.mode("overwrite").option("header", "true").csv("/tmp/recuperativa_i1")
i2.coalesce(1).write.mode("overwrite").option("header", "true").csv("/tmp/recuperativa_i2")

print("=== RESULTADOS CSV EXPORTADOS ===")

spark.stop()
