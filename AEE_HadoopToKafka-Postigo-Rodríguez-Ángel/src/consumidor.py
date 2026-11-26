import json
import os
from kafka import KafkaConsumer

# Archivo de salida indicado en el enunciado de la práctica
LOG_ALERTAS = os.path.join("evidencias", "alertas_detectadas.log")
os.makedirs("evidencias", exist_ok=True)

# Consumidor con confirmación manual de offsets (At-least-once)
# (Usa 'localhost:9092' desde Windows o 'kafka:29092' dentro de Docker/Jupyter)
consumer = KafkaConsumer(
    'telemetria-frio',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-alertas-frio',
    auto_offset_reset='earliest',
    enable_auto_commit=False,  # Requisito obligatorio AEE
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print(" Consumidor escuchando 'telemetria-frio' (grupo-alertas-frio)...")
print(" Filtrando roturas de cadena de frío (temp_c > -18.0 °C)\n")

try:
    for message in consumer:
        datos = message.value
        camion =  datos.get("camion_id")
        temp = datos.get("temp_c") if "temp_c" in datos else datos.get("temperatura")
        particion = message.partition
        offset = message.offset

        print(f"RECIBIDO | Partición: {particion} | Offset: {offset} | Camión: {camion} | Temp: {temp}°C")

        if temp is not None and temp > -18.0:
            print(f" Camion {camion} esta a {temp} °C")

            linea_log = (
                f"ALERTA | Camion: {camion} | Temp: {temp}°C | "
                f"Particion: {particion} | Offset: {offset} | "
                f"TS: {datos.get('timestamp_iso', datos.get('timestamp'))}\n"
            )
            with open(LOG_ALERTAS, "a", encoding="utf-8") as f:
                f.write(linea_log)
                f.flush()

        consumer.commit()

except KeyboardInterrupt:
    print("\n Deteniendo consumidor...")

finally:
    consumer.close()