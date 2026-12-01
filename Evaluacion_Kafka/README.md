# Evaluación Final Práctica — Apache Kafka y Spark Structured Streaming

**Estudiante:** Felipe Castro  
**Asignatura:** Big Data  
**Institución:** INACAP  
**Fecha:** 01/12/2026

## 1. Objetivo

Implementar un flujo de procesamiento Near Real-Time (NRT) utilizando Apache Kafka y Spark Structured Streaming para analizar la disponibilidad de bicicletas compartidas del sistema Bicing de Barcelona.

## 2. Fuente de datos

API Citybikes:

https://api.citybik.es/gbfs/2/bicing/station_status.json

Campos utilizados:

- station_id
- num_bikes_available
- num_docks_available
- last_reported

## 3. Arquitectura

API Citybikes → Productor Python → Apache Kafka → Spark Structured Streaming → Procesamiento batch → JSON → Google Sheets → Looker Studio.

El tópico bicicletas_bicing utiliza tres particiones y un factor de replicación de uno.

El productor consulta la API cada 30 segundos y publica las observaciones individualmente en formato JSON, utilizando station_id como clave.

Spark utiliza un esquema explícito y un checkpoint independiente para recuperar el progreso del procesamiento. Para evitar contabilizar estaciones repetidas, el procesamiento analítico selecciona la última observación de cada estación mediante last_reported y kafka_offset.

## 4. Instrucciones de ejecución

Instalar las dependencias de Python en el entorno virtual:

```bash
pip install requests kafka-python
```

Crear el tópico Kafka:

```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic bicicletas_bicing --partitions 3 --replication-factor 1
```

Ejecutar el productor:

```bash
python productor_citybikes.py
```

Copiar el programa de procesamiento al contenedor Spark:

```bash
docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
```

Ejecutar Spark Structured Streaming:

```bash
docker exec -it spark-master bash -lc '/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming'
```

Después de capturar las observaciones, detener el productor y posteriormente el streaming.

Ejecutar el procesamiento analítico:

```bash
docker exec -it spark-master bash -lc '/spark/bin/spark-submit /tmp/procesamiento_spark.py batch'
```

Recuperar el resultado JSON:

```bash
mkdir -p resultados
docker exec spark-master bash -lc 'cat /tmp/bicing_resultados_eval/json/part-*.json' > resultados/indicadores.json
```

## 5. Resultados obtenidos

| Indicador | Resultado |
|---|---:|
| Estaciones únicas | 547 |
| Bicicletas disponibles | 4185 |
| Espacios libres | 9352 |
| Porcentaje de ocupación | 30.92 % |
| Fecha de cálculo (UTC) | 01/12/2026 18:54:15 |

### Fórmula de ocupación

Ocupación (%) = Bicicletas disponibles / (Bicicletas disponibles + Espacios libres) × 100.

Aplicando los resultados obtenidos:

Ocupación (%) = 4185 / (4185 + 9352) × 100 = 30.92 %

Los resultados obtenidos en Spark coinciden con el archivo JSON exportado y los indicadores visualizados en el dashboard.

## 6. Dashboard público

[Dashboard Bicing Barcelona — Looker Studio](https://datastudio.google.com/reporting/0c670a29-12b1-4028-88cc-724443d8e5e6)

El dashboard contiene:

- Cuadro de resultados de bicicletas disponibles.
- Cuadro de resultados del porcentaje de ocupación.
- Gráfico comparativo de bicicletas disponibles y espacios libres.
- Fecha y hora de corte.
- Cantidad de estaciones analizadas y fuente de datos.

## 7. Evidencias

- evidencias/kafka.png: publicación de eventos, particiones y offsets.
- evidencias/spark.png: indicadores calculados y exportación de resultados.

## 8. Conclusión

Se implementó correctamente un flujo de procesamiento de datos mediante Kafka y Spark, obteniendo indicadores de disponibilidad y ocupación de bicicletas.

La selección de la última observación por estación permitió evitar duplicidades en los indicadores finales. Los resultados fueron exportados en formato JSON y visualizados mediante Google Sheets y Looker Studio, manteniendo la consistencia de los datos durante todo el proceso.
