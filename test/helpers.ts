import { randomUUID } from 'node:crypto';
import type { ShipmentEvent, ShipmentStatus } from '../src/events/schema.js';

export function buildEvent(trackingId: string, status: ShipmentStatus, occurredAt: string): ShipmentEvent {
  return { eventId: randomUUID(), trackingId, status, occurredAt };
}

export async function waitFor(condition: () => boolean, timeoutMs = 15000): Promise<void> {
  const start = Date.now();
  while (!condition()) {
    if (Date.now() - start > timeoutMs) {
      throw new Error('timeout esperando condición');
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}
