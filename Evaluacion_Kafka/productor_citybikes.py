import json
import time
import os
import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = "bicicletas_bicing"
INTERVALO = 30

productor = KafkaProducer(
    bootstrap_servers=BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

try:
    while True:
        respuesta = requests.get(URL, timeout=20)
        respuesta.raise_for_status()

        estaciones = respuesta.json()["data"]["stations"]

        print("\nEstaciones obtenidas:", len(estaciones))
        publicados = 0

        for estacion in estaciones:
            registro = {
                "station_id": str(estacion["station_id"]),
                "num_bikes_available": estacion["num_bikes_available"],
                "num_docks_available": estacion["num_docks_available"],
                "last_reported": estacion["last_reported"]
            }

            confirmacion = productor.send(
                TOPICO,
                key=registro["station_id"],
                value=registro
            ).get(timeout=20)

            publicados += 1

            print(
                "Estacion:", registro["station_id"],
                "| Bicicletas:", registro["num_bikes_available"],
                "| Espacios:", registro["num_docks_available"],
                "| Particion:", confirmacion.partition,
                "| Offset:", confirmacion.offset
            )

        productor.flush()
        print("Total publicado:", publicados)
        print("Proxima consulta en", INTERVALO, "segundos")
        time.sleep(INTERVALO)

except KeyboardInterrupt:
    print("\nProductor detenido.")

finally:
    productor.close()
