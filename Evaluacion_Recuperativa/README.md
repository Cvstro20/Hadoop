# Evaluación Recuperativa - Big Data 2026

**Estudiante:** Felipe Castro  
**Caso:** B. Recuperación evaluación 3, Apache Spark  
**Fecha:** 10 de diciembre de 2026

## 1. Objetivo

En esta evaluación recuperativa me correspondió desarrollar la parte común y el Caso B, correspondiente a la Evaluación N.º 3 de Apache Spark.

El objetivo fue recuperar información del tráfico aéreo en las cercanías del Aeropuerto Internacional Arturo Merino Benítez, almacenar los datos en HDFS y procesarlos mediante PySpark para obtener indicadores sobre la cantidad de observaciones por rango de altitud y la velocidad promedio de las aeronaves.

Durante el desarrollo apliqué los conocimientos y herramientas trabajados durante el semestre, verificando cada etapa del proceso mediante sus respectivas evidencias.

## 2. Infraestructura utilizada

Para desarrollar la evaluación utilicé el entorno trabajado durante el semestre:

- AWS Academy (instancia EC2).
- Ubuntu.
- Docker.
- Hadoop HDFS.
- Apache Spark 2.4.0.
- Scala 2.11.12.
- Java 8.
- Python y PySpark.

Antes de comenzar, verifiqué que los contenedores estuvieran activos, especialmente NameNode, DataNode, Spark Master y Spark Worker.

## 3. Flujo del procesamiento

El flujo que realicé durante la evaluación fue:

**API → JSONL → HDFS → Apache Spark → Indicadores → CSV**

## 4. Parte común: captura de datos

Utilicé la siguiente API para obtener información de las aeronaves:

https://api.adsb.lol/v2/point/-33.393/-70.785/150

Creé un programa en Python llamado `captura_api.py`, encargado de realizar 30 consultas automatizadas con un intervalo de 10 segundos entre consultas.

De cada respuesta extraje las observaciones del arreglo `ac` e incorporé la marca temporal `now` a cada registro.

Los datos fueron almacenados en formato JSON Lines, donde cada línea corresponde a una observación.

### Resultados de la captura

| Indicador | Resultado |
|---|---:|
| Consultas realizadas | 30 |
| Consultas exitosas | 28 |
| Consultas fallidas | 2 |
| Observaciones recuperadas | 99 |
| Porcentaje de consultas exitosas | 93,33 % |

Durante las consultas 10 y 11 se produjeron errores de tiempo de espera en la conexión SSL. El programa continuó ejecutándose sin perder los registros recuperados anteriormente.

Después verifiqué el contenido del archivo JSONL y confirmé que contenía 99 registros.

## 5. Almacenamiento en HDFS

Creé un directorio en HDFS para almacenar los datos recuperados.

Primero copié el archivo al contenedor NameNode mediante `docker cp`. Luego utilicé `hdfs dfs -put` para almacenar el archivo en HDFS.

La ruta utilizada fue:

`hdfs://namenode:8020/user/root/evaluacion_recuperativa/aeronaves.jsonl`

Verifiqué el almacenamiento mediante los comandos `hdfs dfs -ls` y `hdfs dfs -cat`.

El archivo almacenado tenía un tamaño de 67,1 KB y contenía las mismas 99 observaciones del archivo original.

## 6. Lectura y procesamiento mediante Apache Spark

Desarrollé el programa `procesamiento_spark.py` utilizando PySpark.

El programa realiza la lectura directamente desde HDFS mediante `spark.read.json()`, sin utilizar una copia local del archivo de datos.

Para comprobar la lectura utilicé las siguientes funciones:

- `printSchema()`: para conocer la estructura y tipos de datos.
- `show()`: para visualizar las observaciones.
- `count()`: para verificar la cantidad total de registros.

Spark recuperó correctamente las 99 observaciones almacenadas en HDFS.

### Atributos principales

| Atributo | Descripción |
|---|---|
| hex | Identificador de la aeronave |
| flight | Identificador del vuelo |
| alt_baro | Altitud barométrica en pies |
| gs | Velocidad en nudos |
| lat | Latitud |
| lon | Longitud |
| now | Marca temporal de la consulta |

## 7. Transformación y preparación de datos

Seleccioné los atributos necesarios para el análisis, eliminé los espacios innecesarios del identificador del vuelo y convertí la altitud y velocidad a valores numéricos.

Para clasificar las observaciones utilicé los siguientes rangos:

| Rango | Condición |
|---|---|
| En tierra | Valor ground |
| Baja | Menos de 10.000 pies |
| Media | Desde 10.000 hasta menos de 25.000 pies |
| Alta | 25.000 pies o más |

También verifiqué la presencia de altitudes inválidas o ausentes. En los datos recuperados no se encontraron observaciones con altitudes inválidas.

No eliminé las observaciones repetidas de una misma aeronave, ya que la evaluación solicita trabajar con observaciones acumuladas y no con aeronaves únicas.

## 8. Indicador I1 - Cantidad de observaciones por rango de altitud

Utilicé las funciones `groupBy()` y `count()` de Spark para obtener la cantidad de observaciones por cada rango.

### Resultados

| Rango de altitud | Cantidad | Porcentaje |
|---|---:|---:|
| En tierra | 0 | 0 % |
| Baja | 30 | 30,30 % |
| Media | 24 | 24,24 % |
| Alta | 45 | 45,45 % |
| **Total** | **99** | **100 %** |

El rango de altitud alta presentó la mayor cantidad de observaciones, representando aproximadamente el 45 % del total recuperado.

Durante la captura no se registraron observaciones clasificadas como aeronaves en tierra.

## 9. Indicador I2 - Velocidad promedio por rango de altitud

Para calcular este indicador utilicé las funciones `groupBy()` y `avg()` de Spark.

Se excluyeron las observaciones en tierra y aquellas que no cumplieran las condiciones de validez de altitud y velocidad.

### Resultados

| Rango de altitud | Velocidad promedio (nudos) |
|---|---:|
| Baja | 215,27 |
| Media | 377,93 |
| Alta | 420,93 |

Según los datos obtenidos, el rango de altitud alta presentó la mayor velocidad promedio, mientras que el rango de altitud baja presentó la menor.

Estos resultados corresponden únicamente a las observaciones recuperadas durante el periodo de captura.

## 10. Exportación de resultados

Una vez calculados ambos indicadores, exporté los resultados en formato CSV utilizando Apache Spark.

Los archivos generados fueron:

- [Indicador I1](datos/indicador_i1.csv)
- [Indicador I2](datos/indicador_i2.csv)
- [Observaciones originales](datos/aeronaves.jsonl)

## 11. Evidencias de ejecución

| N.º | Evidencia |
|---|---|
| 01 | [Verificación de infraestructura](evidencias/01_infraestructura.png) |
| 02 | [Captura automatizada de la API](evidencias/02_captura_api.png) |
| 03 | [Verificación del archivo JSONL](evidencias/03_verificacion_jsonl.png) |
| 04 | [Almacenamiento en HDFS](evidencias/04_almacenamiento_hdfs.png) |
| 05 | [Lectura de datos con Spark](evidencias/05_lectura_spark.png) |
| 06 | [Esquema de datos y ruta HDFS](evidencias/06_esquema_spark.png) |
| 07 | [Transformación de datos](evidencias/07_transformacion_datos.png) |
| 08 | [Resultado del indicador I1](evidencias/08_indicador_i1.png) |
| 09 | [Resultado del indicador I2](evidencias/09_indicador_i2.png) |
| 10 | [Exportación de resultados CSV](evidencias/10_exportacion_csv.png) |

## 12. Código fuente

- [Captura de datos desde la API](codigo/captura_api.py)
- [Procesamiento e indicadores con PySpark](codigo/procesamiento_spark.py)

## 13. Conclusión

Durante esta evaluación logré aplicar los conocimientos trabajados durante el semestre, desde la recuperación de datos de una API hasta su almacenamiento y procesamiento mediante HDFS y Apache Spark.

A pesar de los dos errores de conexión durante la captura, pude recuperar 99 observaciones y calcular correctamente ambos indicadores.

Finalmente, pude comprobar la importancia de preparar los datos antes de realizar los cálculos y de verificar cada etapa del procesamiento para obtener resultados consistentes.
