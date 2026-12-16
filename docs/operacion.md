# Operación: lag y reproceso

## Medir el lag

El lag es cuántos mensajes tiene un grupo de consumidores sin procesar. Se mide con:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group envios-state
```

La columna `LAG` es el retraso. En Windows (Kafka dentro de WSL) los comandos llevan el prefijo `wsl `.

## Reiniciar los offsets de forma controlada

Para reprocesar desde una posición concreta (el inicio, una fecha o retroceder N mensajes):

1. Detén los consumidores del grupo. Con el grupo activo, el comando de reset falla con `Assignments can only be reset if the group is inactive`.
   - Con `Ctrl+C` el consumidor deja el grupo al instante (apagado ordenado).
   - Si matas el proceso a la fuerza (`Stop-Process -Force` / `kill -9`), hay que esperar el session timeout (30 s) hasta que el grupo pase a `Empty`.
2. Simula primero con `--dry-run`:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --reset-offsets --group envios-state \
  --topic shipments.events --to-earliest --dry-run
```

3. Si el plan es el esperado, ejecútalo de verdad:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --reset-offsets --group envios-state \
  --topic shipments.events --to-earliest --execute
```

Otras opciones: `--to-datetime 2026-12-15T12:00:00.000` o `--shift-by -10` (retroceder 10 mensajes).

## Por qué el reproceso es seguro

Resetear a una posición anterior vuelve a entregar eventos ya procesados. El consumidor lo tolera porque:

- **Idempotencia:** cada `eventId` queda registrado en `processed_events`; al verlo de nuevo se ignora (`duplicate`).
- **No regresión:** `package_state` solo se actualiza si el evento es más nuevo (`occurred_at`); un evento viejo queda como `stale` y no cambia el estado.
- La proyección a `shipments.latest` es un upsert por clave, así que re-publicar no altera el resultado.

Por eso, después de un reset ni la base de datos ni el tópico compactado cambian.
