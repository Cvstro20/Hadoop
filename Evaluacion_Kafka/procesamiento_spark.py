# -*- coding: utf-8 -*-
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, sum as suma, count,
    row_number, current_timestamp, round as redondear, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)
from pyspark.sql.window import Window

BROKER = "kafka:9092"
TOPICO = "bicicletas_bicing"
SALIDA = "/tmp/bicing_eventos_eval"
CHECKPOINT = "/tmp/bicing_checkpoint_eval"
RESULTADOS = "/tmp/bicing_resultados_eval"

spark = (SparkSession.builder
    .master("local[1]")
    .appName("Evaluacion_Citybikes")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", LongType()),
    StructField("num_docks_available", LongType()),
    StructField("last_reported", LongType())
])

modo = sys.argv[1] if len(sys.argv) > 1 else "streaming"

if modo == "streaming":

    entrada = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .load())

    estaciones = (entrada
        .select(
            from_json(
                col("value").cast("string"),
                esquema
            ).alias("datos"),
            col("offset").alias("kafka_offset")
        )
        .select("datos.*", "kafka_offset"))

    validos = estaciones.filter(
        col("station_id").isNotNull() &
        col("last_reported").isNotNull() &
        (col("num_bikes_available") >= 0) &
        (col("num_docks_available") >= 0)
    )

    consulta = (validos.writeStream
        .format("json")
        .outputMode("append")
        .option("path", SALIDA)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start())

    print("Streaming iniciado. Capturando estaciones...")

    try:
        consulta.awaitTermination()
    finally:
        if consulta.isActive:
            consulta.stop()
        spark.stop()

elif modo == "batch":

    registros = spark.read.json(SALIDA)

    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(),
        col("kafka_offset").desc()
    )

    recientes = (registros
        .withColumn("fila", row_number().over(ventana))
        .filter(col("fila") == 1)
        .drop("fila"))

    indicadores = recientes.agg(
        count("station_id").alias("cantidad_estaciones"),
        suma("num_bikes_available").alias(
            "total_bicicletas"
        ),
        suma("num_docks_available").alias(
            "total_espacios_libres"
        )
    )

    capacidad = (
        col("total_bicicletas") +
        col("total_espacios_libres")
    )

    indicadores = indicadores.withColumn(
        "porcentaje_ocupacion",
        when(
            capacidad > 0,
            redondear(
                col("total_bicicletas") / capacidad * 100,
                2
            )
        )
    ).withColumn(
        "fecha_calculo", current_timestamp()
    ).cache()

    print("REGISTROS CAPTURADOS:", registros.count())
    print("ESTACIONES UNICAS:", recientes.count())

    print("=== INDICADORES CITYBIKES ===")
    indicadores.show(truncate=False)

    indicadores.coalesce(1).write.mode(
        "overwrite"
    ).json(RESULTADOS + "/json")

    indicadores.coalesce(1).write.mode(
        "overwrite"
    ).option("header", "true").csv(RESULTADOS + "/csv")

    print("Exportacion finalizada correctamente.")
    spark.stop()

else:
    print("Modo incorrecto. Utilice streaming o batch.")
    spark.stop()
