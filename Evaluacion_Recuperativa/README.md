# Evaluación Recuperativa - Big Data 2026

**Estudiante:** Felipe Castro
**Caso B:** Recuperación evaluación 3 - Apache Spark
**Fecha:** 10 de diciembre de 2026

## Objetivo

Procesar datos del tráfico aéreo cercano al aeropuerto
Arturo Merino Benítez utilizando HDFS y Apache Spark.

## Parte común

Primero verifiqué que los contenedores de Hadoop y Spark
estuvieran funcionando correctamente en AWS Academy.

Realicé 30 consultas automatizadas a la API con un intervalo
de 10 segundos entre consultas.

De las 30 consultas, 28 fueron exitosas y 2 presentaron
errores de conexión SSL. En total recuperé 99 observaciones,
las cuales guardé en formato JSONL incluyendo la marca
temporal now.

## Caso B - Apache Spark

Copié el archivo JSONL al contenedor namenode y luego
lo almacené en HDFS mediante el comando hdfs dfs -put.

Verifiqué que los 99 registros estuvieran almacenados
correctamente.

Después utilicé PySpark para leer directamente los datos
desde HDFS, verificar el esquema, mostrar los registros
y comprobar su cantidad.

Preparé los datos convirtiendo la altitud y velocidad
a valores numéricos y clasificando las observaciones
según su rango de altitud.

## Resultados

### I1 - Cantidad de observaciones por rango de altitud

| Rango | Cantidad |
|---|---:|
| En tierra | 0 |
| Baja | 30 |
| Media | 24 |
| Alta | 45 |
| Total | 99 |

No se encontraron altitudes inválidas o ausentes.

### I2 - Velocidad promedio por rango de altitud

| Rango | Velocidad promedio (nudos) |
|---|---:|
| Baja | 215.27 |
| Media | 377.93 |
| Alta | 420.93 |

Los indicadores fueron calculados sobre las observaciones
acumuladas y no sobre aeronaves únicas.

## Conclusión

Logré almacenar y procesar los datos utilizando HDFS
y Apache Spark. El rango de altitud alta presentó la mayor
cantidad de observaciones y la mayor velocidad promedio.

Los resultados fueron exportados en formato CSV.

## Fuente de datos

https://api.adsb.lol/v2/point/-33.393/-70.785/150

## Archivos de entrega

- codigo/: scripts de captura y procesamiento.
- datos/: registros JSONL y resultados CSV.
- evidencias/: capturas de los procedimientos realizados.
