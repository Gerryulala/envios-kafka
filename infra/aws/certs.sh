#!/bin/sh
# Genera la CA y el keystore PKCS12 del broker para el listener TLS (SASL_SSL).
# Uso (en la EC2):  sh certs.sh <IP_PUBLICA> <PASSWORD>
set -eu

IP="${1:?uso: sh certs.sh <IP_PUBLICA> <PASSWORD>}"
PASSWORD="${2:?uso: sh certs.sh <IP_PUBLICA> <PASSWORD>}"

mkdir -p certs && cd certs

# 1) Autoridad certificadora propia.
openssl req -x509 -newkey rsa:2048 -keyout ca.key -out ca.crt -days 3650 -nodes -subj "/CN=envios-kafka-ca"

# 2) Clave y CSR del broker.
openssl req -newkey rsa:2048 -keyout kafka.key -out kafka.csr -nodes -subj "/CN=kafka"

# 3) SAN: el cliente se conecta por IP, así que el certificado debe incluirla.
cat > kafka.ext <<EOF
subjectAltName = IP:${IP},DNS:localhost
extendedKeyUsage = serverAuth
EOF

# 4) Firma del certificado del broker.
openssl x509 -req -in kafka.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out kafka.crt -days 825 -extfile kafka.ext

# 5) Keystore PKCS12 para el broker.
openssl pkcs12 -export -in kafka.crt -inkey kafka.key -certfile ca.crt -name kafka -out kafka.keystore.p12 -password pass:"${PASSWORD}"

chmod 600 ca.key kafka.key kafka.keystore.p12
echo "Listo. El certificado público para los clientes está en certs/ca.crt"
