import urllib.request
import json
import time

url = "https://api.adsb.lol/v2/point/-33.393/-70.785/150"
total = 0
exitosas = 0

with open("datos/aeronaves.jsonl", "w") as archivo:
    for i in range(30):
        try:
            with urllib.request.urlopen(url, timeout=15) as respuesta:
                datos = json.load(respuesta)

            aeronaves = datos.get("ac", []) or []
            marca_temporal = datos["now"]

            for aeronave in aeronaves:
                aeronave["now"] = marca_temporal
                archivo.write(json.dumps(aeronave) + "\n")

            archivo.flush()
            total += len(aeronaves)
            exitosas += 1

            print("Consulta {}/30 | now: {} | Observaciones: {}".format(
                i + 1, marca_temporal, len(aeronaves)), flush=True)

        except Exception as error:
            print("Error en consulta {}: {}".format(i + 1, error), flush=True)

        if i < 29:
            time.sleep(10)

print("Consultas exitosas:", exitosas)
print("Total de observaciones:", total)
