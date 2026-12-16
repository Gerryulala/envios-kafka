# Semántica exactly-once

## Qué significa

En Kafka hay tres niveles de entrega:

- **At-most-once**: se procesa a lo más una vez (puede haber pérdida). El consumidor confirma antes de procesar.
- **At-least-once**: se procesa al menos una vez (puede haber duplicados). Es el nuestro: el consumidor confirma **después** de procesar.
- **Exactly-once**: se procesa exactamente una vez, sin pérdidas ni duplicados.

## Cómo funcionan las transacciones de Kafka

Exactly-once en Kafka se logra con el **productor transaccional**. El caso típico es
*consume-transform-produce*: se consume de un tópico, se transforma y se produce a otro, y
quieres que **el offset consumido y el mensaje producido se confirmen juntos** (o ninguno).

Mecánica:

1. El productor se registra con un `transactional.id`. El broker le asigna un *producerId* y un
   *epoch* (que detecta reinicios de productores zombi).
2. `producer.sendOffsets(...)` incluye los offsets consumidos dentro de la transacción.
3. Al hacer `commit`, el coordinador de transacciones escribe **marcadores de control** en el log
   y el *commit* se vuelve atómico.
4. Un consumidor con `isolation.level=read_committed` solo ve mensajes de transacciones
   confirmadas; los de transacciones abortadas se filtran.

## Cuándo conviene usarlas

Cuando el efecto del consumidor es **escribir en otro tópico de Kafka** y necesitas que el offset
de entrada y la salida sean atómicos (pipelines de Kafka Streams, ETL, replicación).

## Por qué aquí no la usamos

Nuestro consumidor no escribe en Kafka como efecto principal: escribe en **Postgres**
(`package_state`, `alerts`) y proyecta al tópico compactado. Una transacción de Kafka **no puede
cubrir la escritura en Postgres**, así que no daría exactly-once de verdad.

Lo que hacemos es el patrón estándar para este caso: **at-least-once + idempotencia**.

- El commit del offset es manual, **después** de procesar (no se pierde nada).
- Si el proceso muere entre procesar y confirmar, el mensaje se re-entrega.
- El consumidor registra cada `eventId` en `processed_events` y descarta duplicados, y el estado
  solo avanza si el evento es más nuevo (`occurred_at`).

El resultado es **"efectivamente exactamente una vez"**: el efecto ocurre una sola vez aunque el
mensaje se entregue varias. Y el productor es idempotente (`acks=all`), que es la base de la
producción exactly-once dentro de una sesión.

> Nota: kafkajs tiene soporte experimental de transacciones (`producer.transaction()`), pero no
> aporta aquí por lo anterior: la transacción no abarcaría la base de datos.
