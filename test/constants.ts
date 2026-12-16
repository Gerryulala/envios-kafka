// Nombres de los recursos de prueba. Los usan global-setup (los crea) y
// setup-env (apunta la app a ellos). Son fijos, no hace falta limpiarlos:
// los tests siempre producen y consumen con claves únicas por ejecución.
export const testTopics = {
  events: 'test.shipments.events',
  latest: 'test.shipments.latest',
  retry: 'test.shipments.events.retry',
  dlt: 'test.shipments.events.dlt',
} as const;

export const TEST_DB = 'envios_test';
