# Parte opcional

De las 5 partes opcionales del examen, se resolvieron dos:

## Semántica exactly-once

Documentada en `docs/exactly-once.md`: qué son las transacciones de Kafka, cómo funcionan,
cuándo convienen y por qué en este caso se usa at-least-once + idempotencia
("efectivamente exactamente una vez") en lugar de transacciones.

## Entregas por hora (concepto de Kafka Streams)

Kafka Streams es una librería de Java; no hay equivalente oficial para Node. Se implementó el
mismo concepto —**ventanas de tiempo**— con un consumidor de kafkajs:

- `src/stats/store.ts`: cuenta los eventos `ENTREGADO` agrupados por hora (ventana *tumbling*
  de 1 hora por tiempo de evento), con deduplicación por `eventId`.
- `src/cli/consume-stats.ts`: el consumidor (grupo `envios-stats`).
- El resultado se guarda en la tabla `deliveries_per_hour`.

En Java, esto sería `stream.groupByKey().windowedBy(TimeWindows.of(Duration.ofHours(1))).count()`
con `KStream`; aquí es el mismo resultado con un consumidor plano.

Ver la salida:

```sql
SELECT * FROM deliveries_per_hour ORDER BY hour;
```

## Opcionales no realizados

El examen pide documentar lo que queda sin resolver y cómo se resolvería:

- **Schema Registry** (Avro/Protobuf): se levantaría un contenedor de Schema Registry y se
  reemplazaría `JSON.stringify`/`JSON.parse` por un serializador Avro con el esquema del evento
  registrado, definiendo reglas de compatibilidad (`BACKWARD`). Se descartó porque añade un
  servicio de ~1 GB sin aportar al resto de los objetivos.
- **Kafka Connect**: se desplegaría Kafka Connect con el conector JDBC Sink apuntando a
  Postgres. Sería redundante con el consumidor de estado, que ya hace esa escritura y además
  aplica idempotencia y control de eventos viejos.
- **Testcontainers**: se usaría `@testcontainers/kafka` para levantar un Kafka por prueba.
  En este entorno el Docker vive en WSL y no es visible desde Node en Windows; se requeriría
  exponer el daemon por TCP, lo que se evitó por seguridad.
