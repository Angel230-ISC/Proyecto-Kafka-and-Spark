import json
import csv
import argparse
import os
from kafka import KafkaConsumer

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", required=True)
parser.add_argument("--topics", nargs="+", required=True)
parser.add_argument("--group", required=True)
parser.add_argument("--nombre", required=True)
parser.add_argument("--carpeta", default="data")
args = parser.parse_args()

base = os.path.join(os.path.expanduser("~"), "Desktop", "Proyecto_PD", args.carpeta)
os.makedirs(base, exist_ok=True)

consumer = KafkaConsumer(
    *args.topics,
    bootstrap_servers=[b.strip() for b in args.bootstrap.split(",")],
    group_id=args.group,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda mensaje: json.loads(mensaje.decode("utf-8")),
    key_deserializer=lambda clave: clave.decode("utf-8") if clave else None
)

campos_csv = [
    "id_persona",
    "nombre",
    "apellido",
    "edad",
    "genero",
    "ciudad",
    "estado",
    "ocupacion",
    "nivel_estudios",
    "ingreso_mensual",
    "activo",
    "fecha_registro",
    "error"
]

archivos_json = {}
archivos_csv = {}
writers_csv = {}

print(f"Consumidor iniciado: {args.nombre}")
print(f"Guardando en carpeta: {base}")
print(f"Topics: {args.topics}")
print("Presiona Ctrl + C cuando termine el productor.")

try:
    for mensaje in consumer:
        topic = mensaje.topic
        registro = mensaje.value

        if topic not in archivos_json:
            ruta_json = os.path.join(base, f"{topic}_{args.nombre}.jsonl")
            ruta_csv = os.path.join(base, f"{topic}_{args.nombre}.csv")

            archivos_json[topic] = open(ruta_json, "a", encoding="utf-8", newline="")
            archivos_csv[topic] = open(ruta_csv, "a", encoding="utf-8", newline="")

            writers_csv[topic] = csv.DictWriter(
                archivos_csv[topic],
                fieldnames=campos_csv,
                extrasaction="ignore"
            )

            if os.path.getsize(ruta_csv) == 0:
                writers_csv[topic].writeheader()

        json.dump(registro, archivos_json[topic], ensure_ascii=False)
        archivos_json[topic].write("\n")
        archivos_json[topic].flush()

        writers_csv[topic].writerow(registro)
        archivos_csv[topic].flush()

        print(
            f"[{args.nombre}] topic={topic} "
            f"particion={mensaje.partition} "
            f"offset={mensaje.offset} "
            f"id={registro.get('id_persona')}"
        )

except KeyboardInterrupt:
    print("\nConsumidor detenido manualmente.")

finally:
    for archivo in archivos_json.values():
        archivo.close()

    for archivo in archivos_csv.values():
        archivo.close()

    consumer.close()
    print("Archivos cerrados correctamente.")