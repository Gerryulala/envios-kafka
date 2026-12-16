import { z } from 'zod';

export const shipmentStatusSchema = z.enum(['RECOLECTADO', 'EN_TRANSITO', 'ENTREGADO', 'INCIDENCIA']);

// Contrato del evento que viaja en shipments.events.
export const shipmentEventSchema = z.object({
  eventId: z.uuid(), // identidad del evento; base de la idempotencia
  trackingId: z.string().min(1), // clave de partición en Kafka
  status: shipmentStatusSchema,
  occurredAt: z.iso.datetime(), // ISO 8601 en UTC; define el orden dentro del paquete
  location: z.string().optional(),
  note: z.string().optional(),
});

export type ShipmentEvent = z.infer<typeof shipmentEventSchema>;
export type ShipmentStatus = z.infer<typeof shipmentStatusSchema>;

// Último estado de un paquete. Es lo que se publica en shipments.latest (tópico compactado),
// con trackingId como clave: un registro por paquete, y el más reciente es el que queda.
export const shipmentStateSchema = z.object({
  trackingId: z.string().min(1),
  status: shipmentStatusSchema,
  lastEventId: z.uuid(),
  occurredAt: z.iso.datetime(),
  location: z.string().optional(),
  note: z.string().optional(),
});

export type ShipmentState = z.infer<typeof shipmentStateSchema>;
