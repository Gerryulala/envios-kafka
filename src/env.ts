import 'dotenv/config';

// kafkajs avisa en cada arranque del cambio de partitioner de la v2. Aquí se usa el de por
// defecto (murmur2, compatible con el cliente de Java), así que el aviso solo ensucia los logs.
process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';
