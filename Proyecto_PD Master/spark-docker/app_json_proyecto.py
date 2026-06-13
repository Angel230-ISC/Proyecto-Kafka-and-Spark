import json
import socket
import time
import os
from pyspark import SparkContext

sc = SparkContext(appName="APP_JSON_Proyecto_Spark_Distribuido")
sc.setLogLevel("WARN")

ruta_json = "/data/personas-json_pc1.jsonl"

print("\n========== APP JSON PROYECTO ==========")
print("PC1 carga el JSON y Spark reparte el trabajo entre PC2 y PC3.")
print("Archivo:", ruta_json)

registros = []

with open(ruta_json, "r", encoding="utf-8") as archivo:
    for linea in archivo:
        if linea.strip():
            registros.append(json.loads(linea))

print("\nRegistros cargados en PC1:", len(registros))
print("Campos por registro:", len(registros[0].keys()))

# Se divide la data en 12 particiones.
# Spark reparte esas particiones entre los Workers PC2 y PC3.
rdd = sc.parallelize(registros, 12)

def procesar_particion(indice, iterador):
    worker = socket.gethostname()

    total = 0
    mayores_30 = 0
    ingresos_altos = 0
    activos = 0
    estudiantes = 0
    aguascalientes = 0

    conteo_estado = {}
    suma_ingreso_ocupacion = {}
    conteo_ocupacion = {}

    ejemplos = []

    for persona in iterador:
        total += 1

        if len(ejemplos) < 3:
            ejemplos.append({
                "id_persona": persona["id_persona"],
                "nombre": persona["nombre"],
                "edad": persona["edad"],
                "estado": persona["estado"],
                "ocupacion": persona["ocupacion"],
                "ingreso_mensual": persona["ingreso_mensual"]
            })

        if persona["edad"] > 30:
            mayores_30 += 1

        if persona["ingreso_mensual"] > 30000:
            ingresos_altos += 1

        if persona["activo"] is True:
            activos += 1

        if persona["ocupacion"] == "Estudiante":
            estudiantes += 1

        if persona["estado"] == "Aguascalientes":
            aguascalientes += 1

        estado = persona["estado"]
        conteo_estado[estado] = conteo_estado.get(estado, 0) + 1

        ocupacion = persona["ocupacion"]
        suma_ingreso_ocupacion[ocupacion] = suma_ingreso_ocupacion.get(ocupacion, 0) + persona["ingreso_mensual"]
        conteo_ocupacion[ocupacion] = conteo_ocupacion.get(ocupacion, 0) + 1

    # Evidencia local dentro del Worker.
    # Esto se guarda en PC2 o PC3, dependiendo de qué Worker procesó la partición.
    carpeta_evidencia = "/tmp/resultados_spark"
    os.makedirs(carpeta_evidencia, exist_ok=True)

    archivo_worker = os.path.join(
        carpeta_evidencia,
        f"worker_{worker}_particion_{indice}.json"
    )

    evidencia = {
        "particion": indice,
        "worker": worker,
        "registros_procesados": total,
        "mayores_30": mayores_30,
        "ingresos_mayores_30000": ingresos_altos,
        "activos": activos,
        "estudiantes": estudiantes,
        "aguascalientes": aguascalientes,
        "ejemplos": ejemplos
    }

    with open(archivo_worker, "w", encoding="utf-8") as f:
        json.dump(evidencia, f, ensure_ascii=False, indent=2)

    # Pausa para que puedas ver actividad en PC2 y PC3 con docker stats.
    time.sleep(20)

    return [{
        "particion": indice,
        "worker": worker,
        "registros_procesados": total,
        "mayores_30": mayores_30,
        "ingresos_mayores_30000": ingresos_altos,
        "activos": activos,
        "estudiantes": estudiantes,
        "aguascalientes": aguascalientes,
        "conteo_estado": conteo_estado,
        "suma_ingreso_ocupacion": suma_ingreso_ocupacion,
        "conteo_ocupacion": conteo_ocupacion,
        "ejemplos": ejemplos,
        "archivo_evidencia_worker": archivo_worker
    }]

print("\n========== EJECUTANDO PROCESAMIENTO DISTRIBUIDO ==========")
print("Mientras corre, revisa:")
print("PC1: http://192.168.10.10:8080")
print("PC1: http://192.168.10.10:4040")
print("PC2: docker stats spark-worker1 --no-stream")
print("PC3: docker stats spark-worker2 --no-stream")

resultados = rdd.mapPartitionsWithIndex(procesar_particion).collect()

total = 0
total_mayores_30 = 0
total_ingresos_altos = 0
total_activos = 0
total_estudiantes = 0
total_aguascalientes = 0

conteo_estado_final = {}
suma_ingreso_ocupacion_final = {}
conteo_ocupacion_final = {}

print("\n========== DISTRIBUCION POR WORKER ==========")

for r in resultados:
    print({
        "particion": r["particion"],
        "worker": r["worker"],
        "registros_procesados": r["registros_procesados"],
        "mayores_30": r["mayores_30"],
        "ingresos_mayores_30000": r["ingresos_mayores_30000"],
        "activos": r["activos"],
        "estudiantes": r["estudiantes"],
        "aguascalientes": r["aguascalientes"],
        "archivo_evidencia_worker": r["archivo_evidencia_worker"]
    })

    total += r["registros_procesados"]
    total_mayores_30 += r["mayores_30"]
    total_ingresos_altos += r["ingresos_mayores_30000"]
    total_activos += r["activos"]
    total_estudiantes += r["estudiantes"]
    total_aguascalientes += r["aguascalientes"]

    for estado, cantidad in r["conteo_estado"].items():
        conteo_estado_final[estado] = conteo_estado_final.get(estado, 0) + cantidad

    for ocupacion, suma in r["suma_ingreso_ocupacion"].items():
        suma_ingreso_ocupacion_final[ocupacion] = suma_ingreso_ocupacion_final.get(ocupacion, 0) + suma

    for ocupacion, cantidad in r["conteo_ocupacion"].items():
        conteo_ocupacion_final[ocupacion] = conteo_ocupacion_final.get(ocupacion, 0) + cantidad

print("\n========== RESULTADOS GENERALES ==========")
print("Total de registros procesados:", total)
print("Total mayores de 30 años:", total_mayores_30)
print("Total con ingreso mayor a 30000:", total_ingresos_altos)
print("Total activos:", total_activos)
print("Total estudiantes:", total_estudiantes)
print("Total personas de Aguascalientes:", total_aguascalientes)

print("\n========== CONTEO POR ESTADO ==========")
for estado, cantidad in sorted(conteo_estado_final.items(), key=lambda x: x[1], reverse=True):
    print(estado, cantidad)

print("\n========== PROMEDIO DE INGRESO POR OCUPACION ==========")
for ocupacion, suma in suma_ingreso_ocupacion_final.items():
    promedio = suma / conteo_ocupacion_final[ocupacion]
    print(ocupacion, round(promedio, 2))

print("\n========== EJEMPLOS DE REGISTROS ==========")
for r in resultados[:3]:
    print("Worker:", r["worker"], "Particion:", r["particion"])
    for ejemplo in r["ejemplos"]:
        print(ejemplo)

salida = "/app/resultados_json_spark.txt"

with open(salida, "w", encoding="utf-8") as archivo:
    archivo.write("RESULTADOS APP JSON SPARK DISTRIBUIDO\n")
    archivo.write("PC1 lanza la aplicación Spark.\n")
    archivo.write("PC2 y PC3 procesan particiones como Workers.\n\n")

    archivo.write("Total de registros procesados: " + str(total) + "\n")
    archivo.write("Total mayores de 30 años: " + str(total_mayores_30) + "\n")
    archivo.write("Total con ingreso mayor a 30000: " + str(total_ingresos_altos) + "\n")
    archivo.write("Total activos: " + str(total_activos) + "\n")
    archivo.write("Total estudiantes: " + str(total_estudiantes) + "\n")
    archivo.write("Total personas de Aguascalientes: " + str(total_aguascalientes) + "\n\n")

    archivo.write("DISTRIBUCION POR WORKER:\n")
    for r in resultados:
        archivo.write(str({
            "particion": r["particion"],
            "worker": r["worker"],
            "registros_procesados": r["registros_procesados"],
            "mayores_30": r["mayores_30"],
            "ingresos_mayores_30000": r["ingresos_mayores_30000"],
            "activos": r["activos"],
            "estudiantes": r["estudiantes"],
            "aguascalientes": r["aguascalientes"],
            "archivo_evidencia_worker": r["archivo_evidencia_worker"]
        }) + "\n")

    archivo.write("\nCONTEO POR ESTADO:\n")
    for estado, cantidad in conteo_estado_final.items():
        archivo.write(f"{estado}: {cantidad}\n")

    archivo.write("\nPROMEDIO INGRESO POR OCUPACION:\n")
    for ocupacion, suma in suma_ingreso_ocupacion_final.items():
        promedio = suma / conteo_ocupacion_final[ocupacion]
        archivo.write(f"{ocupacion}: {round(promedio, 2)}\n")

print("\nArchivo generado en PC1:", salida)
print("También se generaron archivos locales en cada Worker dentro de:")
print("/tmp/resultados_spark")
print("APP JSON finalizada correctamente.")

sc.stop()