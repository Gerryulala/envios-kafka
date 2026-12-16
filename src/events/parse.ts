import { shipmentEventSchema, type ShipmentEvent } from './schema.js';

// Mensaje que nunca va a poder procesarse: JSON corrupto, esquema inválido o clave incoherente.
// No se reintenta; se envía directo al DLT.
export class PoisonMessageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PoisonMessageError';
  }
}

export function parseEvent(key: Buffer | null, value: Buffer | null): ShipmentEvent {
  if (value === null) {
    throw new PoisonMessageError('El mensaje no tiene valor');
  }

  let json: unknown;
  try {
    json = JSON.parse(value.toString('utf8'));
  } catch (error) {
    throw new PoisonMessageError(`JSON inválido: ${(error as Error).message}`);
  }

  const result = shipmentEventSchema.safeParse(json);
  if (!result.success) {
    const issues = result.error.issues.map((i) => `${i.path.join('.') || '(raíz)'}: ${i.message}`).join('; ');
    throw new PoisonMessageError(`Esquema inválido: ${issues}`);
  }

  const event = result.data;
  if (key !== null && key.toString('utf8') !== event.trackingId) {
    throw new PoisonMessageError(
      `La clave "${key.toString('utf8')}" no coincide con trackingId "${event.trackingId}"`,
    );
  }
  return event;
}
