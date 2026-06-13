import json
import random
from datetime import datetime, timedelta
import os

TOTAL = 100000

base = os.path.join(os.path.expanduser("~"), "Desktop", "Proyecto_PD", "data")
os.makedirs(base, exist_ok=True)

ruta = os.path.join(base, "personas_spark.jsonl")

nombres = [
    "Ana", "Luis", "Carlos", "Maria", "Jose", "Sofia", "Miguel", "Diana", "Juan", "Valeria",
    "Pedro", "Fernanda", "Jorge", "Andrea", "Ricardo", "Paola", "Manuel", "Camila", "Diego", "Renata",
    "Alejandro", "Mariana", "Emilio", "Daniela", "Raul", "Gabriela", "Hector", "Lucia", "Fernando", "Elena",
    "Arturo", "Monica", "Oscar", "Patricia", "Rafael", "Claudia", "Adrian", "Natalia", "Ivan", "Karla",
    "Eduardo", "Carolina", "Alberto", "Melissa", "Roberto", "Alicia", "Enrique", "Brenda", "Francisco", "Ximena",
    "Angel", "Cristian", "Fatima", "Sebastian", "Regina", "Alan", "Victoria", "Julian", "Isabella", "Mateo"
]

apellidos = [
    "Lopez", "Garcia", "Martinez", "Hernandez", "Perez", "Gomez", "Ramirez", "Torres",
    "Sanchez", "Flores", "Rivera", "Vargas", "Castillo", "Morales", "Ortiz", "Cruz",
    "Reyes", "Gutierrez", "Mendoza", "Rojas", "Aguilar", "Medina", "Chavez", "Delgado",
    "Romero", "Navarro", "Silva", "Guerrero", "Dominguez", "Castro", "Vega", "Pacheco",
    "Soto", "Campos", "Salazar", "Acosta", "Miranda", "Juarez", "Valdez", "Cortes",
    "Luna", "Molina", "Cabrera", "Escobar", "Mejia", "Rangel", "Padilla", "Fuentes"
]

generos = [
    "M", "F", "Otro", "No especificado"
]

ciudades = [
    "Aguascalientes", "Guadalajara", "Leon", "Zacatecas", "Queretaro", "CDMX",
    "Monterrey", "Puebla", "Toluca", "Morelia", "Tepic", "Colima", "Merida", "Cancun",
    "Tijuana", "Mexicali", "Hermosillo", "Culiacan", "Mazatlan", "Durango", "Torreon",
    "Saltillo", "Chihuahua", "Ciudad Juarez", "San Luis Potosi", "Irapuato", "Celaya",
    "Puerto Vallarta", "Uruapan", "Cuernavaca", "Acapulco", "Oaxaca", "Tuxtla Gutierrez",
    "Villahermosa", "Campeche", "La Paz", "Reynosa", "Matamoros", "Tampico", "Xalapa",
    "Veracruz", "Coatzacoalcos", "Tlaxcala", "Pachuca"
]

estados = [
    "Aguascalientes", "Jalisco", "Guanajuato", "Zacatecas", "Queretaro", "CDMX",
    "Nuevo Leon", "Puebla", "Estado de Mexico", "Michoacan", "Nayarit", "Colima",
    "Yucatan", "Quintana Roo", "Baja California", "Sonora", "Sinaloa", "Durango",
    "Coahuila", "Chihuahua", "San Luis Potosi", "Morelos", "Guerrero", "Oaxaca",
    "Chiapas", "Tabasco", "Campeche", "Baja California Sur", "Tamaulipas", "Veracruz",
    "Tlaxcala", "Hidalgo"
]

ocupaciones = [
    "Estudiante", "Empleado", "Comerciante", "Programador", "Docente", "Tecnico",
    "Ingeniero", "Contador", "Administrador", "Medico", "Enfermero", "Abogado",
    "Arquitecto", "Disenador", "Vendedor", "Chofer", "Mecanico", "Electricista",
    "Carpintero", "Cocinero", "Mesero", "Recepcionista", "Analista de datos",
    "Soporte tecnico", "Desarrollador web", "Desarrollador movil", "Tester QA",
    "Gerente", "Supervisor", "Operador", "Almacenista", "Repartidor", "Consultor",
    "Investigador", "Psicologo", "Veterinario", "Fotografo", "Barbero", "Estilista"
]

niveles = [
    "Preparatoria", "Licenciatura", "Maestria", "Doctorado",
    "Secundaria", "Carrera tecnica", "TSU", "Diplomado",
    "Especialidad", "Certificacion", "Posgrado", "Primaria"
]
def fecha_random():
    inicio = datetime(2026, 1, 1)
    dias = random.randint(0, 180)
    return (inicio + timedelta(days=dias)).strftime("%Y-%m-%d")

with open(ruta, "w", encoding="utf-8") as archivo:
    for i in range(1, TOTAL + 1):
        persona = {
            "id_persona": i,
            "nombre": random.choice(nombres),
            "apellido": random.choice(apellidos),
            "edad": random.randint(16, 65),
            "genero": random.choice(generos),
            "correo": f"persona{i}@example.com",
            "ciudad": random.choice(ciudades),
            "estado": random.choice(estados),
            "ocupacion": random.choice(ocupaciones),
            "nivel_estudios": random.choice(niveles),
            "ingreso_mensual": round(random.uniform(1500, 60000), 2),
            "activo": random.choice([True, False]),
            "fecha_registro": fecha_random()
        }

        archivo.write(json.dumps(persona, ensure_ascii=False) + "\n")

print("Archivo JSON generado correctamente")
print("Ruta:", ruta)
print("Total de registros:", TOTAL)
print("Campos por registro: 13")