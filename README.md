# Seguimiento de envíos con Apache Kafka

Los cambios de estado de cada paquete de una paquetería se publican en Kafka y varios consumidores
los procesan: uno mantiene el último estado, otro genera alertas.

## Arquitectura

```
Productor (key = trackingId, acks=all, idempotente)
        │
        ▼
shipments.events (6 particiones)
        │
        ├─► consumidor de estado  ─► package_state (Postgres) + shipments.latest (compactado)
        │        └─► reintentos ─► shipments.events.retry ─► ... ─► shipments.events.dlt
        ├─► consumidor de alertas ─► alerts (Postgres)
        └─► reconstructor (lee shipments.latest desde el inicio y compara)
```

## Requisitos

- Node.js 20+ y pnpm
- Docker (Kafka y Postgres locales)

## Levantar el entorno

```powershell
Copy-Item .env.example .env
wsl docker compose up -d
```

El primer arranque crea los tópicos (`infra/create-topics.sh`) y las tablas
(`infra/init-db.sql`). En Windows, Kafka corre dentro de WSL: los comandos de Docker llevan el
prefijo `wsl `.

## Comandos

```powershell
pnpm produce --demo            # publica una secuencia de ejemplo
pnpm consume:state             # consumidor de estado (3 instancias = 3 terminales)
pnpm consume:state-retry       # consumidor de reintentos
pnpm consume:alerts            # consumidor de alertas
pnpm consume:stats             # entregas por hora (parte opcional)
pnpm rebuild                   # reconstruye el estado y compara
pnpm test                      # pruebas (orden, idempotencia, DLT)
pnpm typecheck                 # verificación de tipos
```

## Despliegue en AWS

El broker corre en una instancia EC2 (KRaft en Docker) con TLS + SASL/SCRAM en el listener
externo. Ver `docs/despliegue-aws.md` e `infra/aws/`.

## Operación

Medir lag y reiniciar offsets: `docs/operacion.md`.

## Limpiar

```powershell
wsl docker compose down -v
```

En AWS, terminar la instancia EC2 (y soltar la Elastic IP si se usó) para no generar costos.
