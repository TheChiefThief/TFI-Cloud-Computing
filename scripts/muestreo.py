import time
import json
import threading
from datetime import datetime, timezone
from google.cloud import pubsub_v1

PROJECT_ID = "tfi-cloud-taxis-2026" 
SUB_ID = "sub-muestreo-10min"
TOPIC_PATH = "projects/pubsub-public-data/topics/taxirides-realtime"

subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(PROJECT_ID, SUB_ID)

# Si quedó alguna suscripción colgada de antes, la limpiamos primero
try:
    subscriber.delete_subscription(request={"subscription": sub_path})
except Exception:
    pass

# 1. Crear suscripción temporal
subscriber.create_subscription(request={"name": sub_path, "topic": TOPIC_PATH})
print("Suscripción creada. Esperando 3 segundos para propagación...")
time.sleep(3)

registros = []
total_bytes = 0
lock = threading.Lock()
DURACION = 600  # 10 minutos exactos

def callback(message):
    global total_bytes
    raw = message.data
    now_utc = datetime.now(timezone.utc)
    try:
        data = json.loads(raw.decode("utf-8"))
        data["_publish_time"] = message.publish_time.isoformat()
        data["_pull_time"] = now_utc.isoformat()
        with lock:
            total_bytes += len(raw)
            registros.append(data)
    except Exception:
        pass
    message.ack()

print("Muestreando durante 10 minutos (Streaming Pull)...")
streaming_pull_future = subscriber.subscribe(sub_path, callback=callback)

try:
    # Esperamos los 10 minutos mostrando progreso cada 60 segundos
    for minuto in range(1, 11):
        time.sleep(60)
        print(f"Minuto {minuto}/10 completado - Mensajes capturados hasta ahora: {len(registros)}")
finally:
    streaming_pull_future.cancel()
    try:
        streaming_pull_future.result(timeout=5)
    except Exception:
        pass
    # 2. BORRAR SUSCRIPCIÓN OBLIGATORIAMENTE AL TERMINAR
    subscriber.delete_subscription(request={"subscription": sub_path})
    print("Suscripción eliminada correctamente.")

# Guardar muestra completa y muestra liviana para Git
with open("muestra_10min_completa.jsonl", "w") as f:
    for r in registros:
        f.write(json.dumps(r) + "\n")

with open("sample_dev_5000.jsonl", "w") as f:
    for r in registros[:5000]:
        f.write(json.dumps(r) + "\n")

print(f"\n--- RESUMEN FINAL ---")
print(f"Total mensajes: {len(registros)} | Bytes totales: {total_bytes}")
print(f"Tasa promedio: {len(registros)/DURACION:.2f} msg/s | {(total_bytes/1024)/DURACION:.2f} KB/s")
