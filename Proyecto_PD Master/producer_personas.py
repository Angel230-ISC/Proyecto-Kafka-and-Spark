import json
import random
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = [
    "192.168.10.10:9092",
    "192.168.10.11:9092",
    "192.168.10.12:9092"
]

TOPICS = [
    "personas-json",
    "estudiantes-json",
    "ingresos-altos-json",
    "activos-json",
    "errores-json"
]

TOTAL_DATOS = 100000

nombres = ["Ana", "Luis", "Carlos", "Maria", "Jose", "Sofia", "Pedro", "Laura"]
apellidos = ["Lopez", "Garcia", "Martinez", "Hernandez", "Perez", "Ramirez"]
ciudades = ["Aguascalientes", "Guadalajara", "Leon", "Zacatecas", "CDMX"]
estados = ["Aguascalientes", "Jalisco", "Guanajuato", "Zacatecas", "CDMX"]
ocupaciones = ["Estudiante", "Empleado", "Comerciante", "Programador", "Docente"]
niveles = ["Preparatoria", "Licenciatura", "Maestria", "Doctorado"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda dato: json.dumps(dato).encode("utf-8"),
    key_serializer=lambda clave: str(clave).encode("utf-8")
)

def generar_persona(id_persona):
    edad = random.randint(16, 65)
    ingreso = round(random.uniform(1500, 60000), 2)
    ocupacion = random.choice(ocupaciones)
    activo = random.choice([True, False])

    fecha = datetime.now() - timedelta(days=random.randint(0, 365))

    return {
        "id_persona": id_persona,
        "nombre": random.choice(nombres),
        "apellido": random.choice(apellidos),
        "edad": edad,
        "genero": random.choice(["M", "F"]),
        "ciudad": random.choice(ciudades),
        "estado": random.choice(estados),
        "ocupacion": ocupacion,
        "nivel_estudios": random.choice(niveles),
        "ingreso_mensual": ingreso,
        "activo": activo,
        "fecha_registro": fecha.strftime("%Y-%m-%d")
    }

print("Iniciando envío de datos...")

for i in range(1, TOTAL_DATOS + 1):
    persona = generar_persona(i)

    # Topic principal: todos los registros
    producer.send(
        "personas-json",
        key=persona["id_persona"],
        value=persona
    )

    # Topic estudiantes
    if persona["ocupacion"] == "Estudiante":
        producer.send(
            "estudiantes-json",
            key=persona["id_persona"],
            value=persona
        )

    # Topic ingresos altos
    if persona["ingreso_mensual"] >= 30000:
        producer.send(
            "ingresos-altos-json",
            key=persona["id_persona"],
            value=persona
        )

    # Topic activos
    if persona["activo"] is True:
        producer.send(
            "activos-json",
            key=persona["id_persona"],
            value=persona
        )

    # Topic errores, simulando algunos registros con problema
    if random.randint(1, 100) <= 2:
        error = persona.copy()
        error["error"] = "Registro simulado con posible inconsistencia"
        producer.send(
            "errores-json",
            key=persona["id_persona"],
            value=error
        )

    if i % 10000 == 0:
        print(f"Enviados {i} registros...")

producer.flush()
producer.close()

print("Envío terminado correctamente.")