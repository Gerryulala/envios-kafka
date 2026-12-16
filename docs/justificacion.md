# Justificación

## Kafka vs SQS para este caso

SQS es una cola: un mensaje lo consume un consumidor y luego desaparece. No mantiene historia
reprocesable, no permite que varios consumidores independientes lean el mismo flujo, y su cola
FIFO está limitada a 300 mensajes/segundo.

Este caso necesita exactamente lo que SQS no da:

- **Varios consumidores independientes** del mismo flujo: uno mantiene el último estado y otro
  genera alertas. En Kafka eso es un consumer group por consumidor.
- **Historia re-procesable**: para reconstruir el estado desde el inicio (reconstructor) y para
  reiniciar offsets y reprocesar.
- **Orden por paquete**: con la clave `trackingId`, todos los eventos de un paquete van a la misma
  partición y en orden. SQS FIFO ordena por cola, no por clave.
- **Compactación**: `shipments.latest` conserva solo el último estado por paquete.

SQS encajaría si el objetivo fuera "procesar y descartar" con un único consumidor y sin necesidad
de reconstruir nada.

## Cuántas particiones y por qué

**6 particiones.** El paralelismo máximo de un consumer group es igual al número de particiones:
6 particiones permiten hasta 6 consumidores en paralelo. Con las 3 instancias de la demo, quedan
2 particiones por instancia.

- El orden **solo se garantiza dentro de una partición**, nunca globalmente. Por eso la clave es
  `trackingId`: el orden importa por paquete, no entre paquetes.
- Más particiones dan más paralelismo pero más overhead (un archivo de log y réplicas por
  partición). Aumentar las particiones después **rompe el orden** de las claves existentes
  (cambia el mapeo clave → partición), así que el número se elige de antemano.
- Factor de replicación 1 en el entorno de prueba (un solo broker). En producción, 3 brokers con
  `min.insync.replicas=2`.

## Garantías de entrega

- **Productor**: `acks=all` + productor idempotente + reintentos. El broker confirma cuando las
  réplicas escribieron, y no se pierden mensajes; dentro de una sesión no hay duplicados.
- **Consumidor**: entrega **al menos una vez** (at-least-once). El commit es manual, después de
  procesar. Si el proceso muere entre procesar y confirmar, el mensaje se re-entrega.
- **Idempotencia**: como la entrega es al menos una vez, el consumidor registra cada `eventId`
  en `processed_events` y descarta duplicados. El resultado es "exactamente una vez efectivo":
  el efecto ocurre una sola vez aunque el mensaje se entregue varias.
