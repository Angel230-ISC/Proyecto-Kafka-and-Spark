import json
import argparse
import os
from kafka import KafkaConsumer

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", required=True)
parser.add_argument("--topics", nargs="+", required=True)
parser.add_argument("--group", required=True)
parser.add_argument("--nombre", required=True)

args = parser.parse_args()

carpeta = f"datos_recibidos_{args.nombre}"
os.makedirs(carpeta, exist_ok=True)

consumer = KafkaConsumer(
    *args.topics,
    bootstrap_servers=args.bootstrap.split(","),
    group_id=args.group,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda mensaje: json.loads(mensaje.decode("utf-8"))
)

print(f"Consumidor iniciado: {args.nombre}")
print(f"Guardando archivos en carpeta: {carpeta}")
print(f"Topics: {args.topics}")

archivos = {}

try:
    for mensaje in consumer:
        topic = mensaje.topic

        if topic not in archivos:
            ruta = os.path.join(carpeta, f"{topic}_{args.nombre}.json")
            archivos[topic] = open(ruta, "a", encoding="utf-8")

        registro = mensaje.value

        json.dump(registro, archivos[topic], ensure_ascii=False)
        archivos[topic].write("\n")
        archivos[topic].flush()

        print(
            f"[{args.nombre}] topic={topic} "
            f"particion={mensaje.partition} "
            f"offset={mensaje.offset}"
        )

except KeyboardInterrupt:
    print("Consumidor detenido manualmente.")

finally:
    for archivo in archivos.values():
        archivo.close()
    consumer.close()