import 'dotenv/config';

// kafkajs avisa en cada arranque del cambio de partitioner de la v2. Aquí se usa el de por
// defecto (murmur2, compatible con el cliente de Java), así que el aviso solo ensucia los logs.
process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';

// kafkajs 2.2.4 programa un setTimeout con valor negativo cuando su cola de peticiones está
// vacía (network/requestQueue). Node lo reporta como TimeoutNegativeWarning, aunque el
// temporizador se ajusta a 1 ms y no tiene efecto. Se filtra solo esa advertencia.
const defaultWarningListener = process.listeners('warning')[0] as ((warning: Error) => void) | undefined;
process.removeAllListeners('warning');
process.on('warning', (warning) => {
  if (warning.name !== 'TimeoutNegativeWarning') {
    defaultWarningListener?.(warning);
  }
});
