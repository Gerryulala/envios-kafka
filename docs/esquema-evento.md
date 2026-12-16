# Esquema del evento

Un evento representa un cambio de estado de un paquete. Viaja en `shipments.events` en JSON UTF-8,
con `trackingId` como clave de partición.

## Campos

| Campo | Tipo | Obligatorio | Descripción |
|---|---|---|---|
| `eventId` | string (UUID v4) | sí | Identidad del evento; base de la idempotencia del consumidor |
| `trackingId` | string | sí | Identificador del paquete; **clave de Kafka** (decide la partición) |
| `status` | enum | sí | `RECOLECTADO`, `EN_TRANSITO`, `ENTREGADO`, `INCIDENCIA` |
| `occurredAt` | string (ISO 8601 UTC) | sí | Momento en que ocurrió; define cuál es el estado más reciente |
| `location` | string | no | Dónde ocurrió el evento |
| `note` | string | no | Nota libre |

## Ejemplo

```json
{
  "eventId": "59a1c507-8ce8-4859-8dc1-03c9adf77e0b",
  "trackingId": "TRK-1001",
  "status": "EN_TRANSITO",
  "occurredAt": "2026-12-15T23:48:06.019Z",
  "location": "CDMX"
}
```

## Último estado (`shipments.latest`)

El tópico compactado guarda un registro por paquete:

```json
{
  "trackingId": "TRK-1001",
  "status": "ENTREGADO",
  "lastEventId": "155f7511-...",
  "occurredAt": "2026-12-15T23:48:06.025Z",
  "location": "CDMX"
}
```

## Reglas

- **Clave = trackingId**: el hash de la clave (murmur2, igual que el cliente de Java) decide la
  partición; todos los eventos de un paquete quedan ordenados en la misma partición.
- **Validación en el código**: el esquema se define y valida con zod en `src/events/schema.ts`
  (`shipmentEventSchema`). El productor valida antes de publicar y el consumidor rechaza lo que
  no cumple (va al DLT).
- **Compatibilidad**: agregar campos opcionales es compatible hacia atrás; cambiar o quitar campos
  no lo es. El `eventId` no debe reutilizarse nunca.
