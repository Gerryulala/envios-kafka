-- Esquema de la base de datos del consumidor de estado.

-- Eventos ya procesados por cada grupo de consumidores.
-- La clave primaria (consumer_group, event_id) es lo que hace idempotente el procesamiento:
-- el segundo intento de insertar el mismo event_id no devuelve fila.
CREATE TABLE IF NOT EXISTS processed_events (
  consumer_group TEXT        NOT NULL,
  event_id       UUID        NOT NULL,
  processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, event_id)
);

-- Último estado conocido de cada paquete.
CREATE TABLE IF NOT EXISTS package_state (
  tracking_id   TEXT        PRIMARY KEY,
  status        TEXT        NOT NULL,
  last_event_id UUID        NOT NULL,
  occurred_at   TIMESTAMPTZ NOT NULL,
  location      TEXT,
  note          TEXT,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Alertas generadas por el consumidor de alertas ante una incidencia.
CREATE TABLE IF NOT EXISTS alerts (
  id          BIGSERIAL PRIMARY KEY,
  tracking_id TEXT        NOT NULL,
  event_id    UUID        NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Entregas por hora (ventana de tiempo): lo que llena el consumidor de estadísticas.
CREATE TABLE IF NOT EXISTS deliveries_per_hour (
  hour       TIMESTAMPTZ PRIMARY KEY,
  deliveries BIGINT      NOT NULL DEFAULT 0
);
