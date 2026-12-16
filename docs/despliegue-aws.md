# Despliegue en AWS

## Por qué Kafka en EC2 y no MSK

- **MSK** es administrado y trae TLS e IAM resueltos, pero el costo es alto (mínimo 3 brokers,
  ~$0.25/h cada uno) y la configuración fina (particiones, compactación, `segment.ms`) se hace
  igual a mano. Para esta prueba es sobredimensionado.
- **EC2 + Docker** da control total, alcanza con un solo broker y cuesta ~$20/mes. Es la opción
  adecuada para un entorno de prueba de nivel medio.

## Configuración real

| Aspecto | Valor |
|---|---|
| Instancia | `t3.small` (2 vCPU, 2 GiB), Ubuntu 26.04 LTS, 15 GiB EBS gp3, us-east-2 |
| Broker | Apache Kafka 3.8.0 en Docker, modo KRaft (broker + controller, sin ZooKeeper) |
| Persistencia | volumen `./kafka-data` montado en el directorio de logs |
| Listeners | `INTERNAL` en `127.0.0.1:29092` (PLAINTEXT, solo loopback) y `EXTERNAL` en `:9092` |
| Autenticación | SASL/SCRAM-SHA-256, usuario `app` (credenciales en el metadata log de KRaft) |
| TLS | CA propia; certificado del broker con SAN = IP pública; keystore PKCS12 |
| Red | VPC por defecto, subred pública |
| Security group | entradas solo para `22` (SSH) y `9092` (Kafka) desde mi IP pública `/32` |

El listener externo exige TLS y SCRAM; sin ambos no hay conexión. El listener interno queda en
loopback para administración y nunca se expone.

Los scripts están en `infra/aws/` (`certs.sh`, `docker-compose.yml`, `kafka_server_jaas.conf` y `.env.example`).

## Costo estimado (us-east-2, verificar en la calculadora de AWS)

| Recurso | Costo/mes |
|---|---|
| `t3.small` on-demand | ~$15.00 |
| EBS gp3 15 GiB | ~$1.20 |
| IPv4 pública | ~$3.65 |
| **Total** | **~$20.00** |

Al terminar se elimina la instancia (y la Elastic IP si se usó) para no generar costos.
