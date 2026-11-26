import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = 'telemetria-frio'
CAMIONES = ['CAMION-01', 'CAMION-02', 'CAMION-03']

print("Enviando telemetría a Kafka...")
try:
    for _ in range(71):

        camion_id = random.choice(CAMIONES)
        
        temperatura = round(random.uniform(-22.0, -15.0), 2)
        
        payload = {
            "camion_id": camion_id,
            "timestamp": datetime.now().isoformat(),
            "temperatura": temperatura,
            "latitud": round(random.uniform(37.3, 37.4), 4),
            "longitud": round(random.uniform(-6.0, -5.9), 4)
        }
        
        future = producer.send(TOPIC, key=camion_id, value=payload)
        metadata = future.get(timeout=10)
        
        print(f"ENVIADO: [{camion_id}] Temp: {temperatura}°C | "
              f"Partición: {metadata.partition} | Offset: {metadata.offset}")
        time.sleep(1)

except KeyboardInterrupt:
    print("\n Deteniendo el productor...")

finally:
    producer.flush()
    producer.close()