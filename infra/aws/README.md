# Broker Kafka en EC2 (KRaft + TLS + SASL/SCRAM)

## Archivos

- `certs.sh`: genera la CA y el keystore PKCS12 del broker.
- `docker-compose.yml`: broker con listener externo `SASL_SSL`.
- `.env.example`: `PUBLIC_IP` y `KAFKA_KEYSTORE_PASSWORD` (el `.env` real no se sube al repo).

## Procedimiento (una vez, dentro de la EC2)

```sh
# 1. Genera los certificados (openssl viene en Ubuntu; si no: sudo apt install -y openssl)
sh certs.sh <IP_PUBLICA> <PASSWORD>

# 2. Crea el .env
cp .env.example .env
# edita .env: PUBLIC_IP=<IP_PUBLICA> y KAFKA_KEYSTORE_PASSWORD=<PASSWORD>

# 3. Reinicia el broker con la nueva configuración
docker compose down
docker compose up -d

# 4. Crea el usuario SCRAM usando el listener interno (loopback, sin TLS)
docker exec kafka-broker /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:29092 \
  --alter --add-config 'SCRAM-SHA-256=[password=<PASSWORD>]' \
  --entity-type users --entity-name app
```

## En tu máquina local

```sh
# 5. Copia el certificado público de la CA (no es secreto)
scp -i <llave>.pem ubuntu@<IP_PUBLICA>:~/kafka/certs/ca.crt ./certs/ca.crt
```

En tu `.env` local:

```dotenv
KAFKA_BROKERS=<IP_PUBLICA>:9092
KAFKA_SSL_CA_PATH=certs/ca.crt
KAFKA_SASL_USERNAME=app
KAFKA_SASL_PASSWORD=<PASSWORD>
```

Y verifica con `pnpm produce --demo` y `pnpm consume:state`.

## Seguridad

- Security group: 22 (SSH) y 9092 (Kafka) solo desde tu IP pública.
- 29092 queda en loopback (`127.0.0.1`), nunca expuesto a internet.
- El listener externo exige TLS + usuario SCRAM; sin ambos no hay conexión.
