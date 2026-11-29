-- =====================================================================
-- Esquema PostgreSQL - Music Streaming Service (Final Project Part II)
-- Ejecutar conectado a la base musicdb:
--   docker exec -i postgres-iteso1 psql -U postgres -d musicdb < schema.sql
-- Todas las fechas se guardan en UTC.
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1) Tablas finales
-- ---------------------------------------------------------------------

-- Dimension de canciones (se llena/actualiza desde el stream con upsert)
CREATE TABLE IF NOT EXISTS songs (
    song_id       INTEGER      PRIMARY KEY,
    title         VARCHAR(200) NOT NULL,
    artist        VARCHAR(150) NOT NULL,
    genre         VARCHAR(50)  NOT NULL,
    duration_sec  INTEGER      NOT NULL CHECK (duration_sec > 0),
    last_seen_at  TIMESTAMP    NOT NULL DEFAULT now()
);

-- Eventos individuales (play / skip / like) tal como llegan de Kafka
CREATE TABLE IF NOT EXISTS listening_events (
    event_id           UUID        PRIMARY KEY,
    event_type         VARCHAR(10) NOT NULL CHECK (event_type IN ('play', 'skip', 'like')),
    user_id            VARCHAR(10) NOT NULL,
    subscription_plan  VARCHAR(20) NOT NULL,
    country            CHAR(2)     NOT NULL,
    device             VARCHAR(20) NOT NULL,
    song_id            INTEGER     NOT NULL REFERENCES songs (song_id),
    listened_sec       INTEGER     NOT NULL CHECK (listened_sec >= 0),
    event_time         TIMESTAMP   NOT NULL,
    ingested_at        TIMESTAMP   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_events_time ON listening_events (event_time);
CREATE INDEX IF NOT EXISTS idx_events_song ON listening_events (song_id);

-- Agregado por ventana de 1 minuto y genero
CREATE TABLE IF NOT EXISTS genre_minute_stats (
    window_start        TIMESTAMP    NOT NULL,
    window_end          TIMESTAMP    NOT NULL,
    genre               VARCHAR(50)  NOT NULL,
    plays               INTEGER      NOT NULL DEFAULT 0 CHECK (plays >= 0),
    skips               INTEGER      NOT NULL DEFAULT 0 CHECK (skips >= 0),
    likes               INTEGER      NOT NULL DEFAULT 0 CHECK (likes >= 0),
    unique_listeners    INTEGER      NOT NULL DEFAULT 0,
    total_listened_sec  BIGINT       NOT NULL DEFAULT 0,
    avg_listened_sec    NUMERIC(8,2),
    skip_rate           NUMERIC(5,4) CHECK (skip_rate BETWEEN 0 AND 1),
    updated_at          TIMESTAMP    NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, genre),
    CHECK (window_end > window_start)
);

-- Agregado por ventana de 1 minuto y cancion
CREATE TABLE IF NOT EXISTS song_minute_stats (
    window_start        TIMESTAMP NOT NULL,
    window_end          TIMESTAMP NOT NULL,
    song_id             INTEGER   NOT NULL,
    title               VARCHAR(200) NOT NULL,
    artist              VARCHAR(150) NOT NULL,
    plays               INTEGER   NOT NULL DEFAULT 0 CHECK (plays >= 0),
    skips               INTEGER   NOT NULL DEFAULT 0 CHECK (skips >= 0),
    likes               INTEGER   NOT NULL DEFAULT 0 CHECK (likes >= 0),
    total_listened_sec  BIGINT    NOT NULL DEFAULT 0,
    updated_at          TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, song_id),
    CHECK (window_end > window_start)
);

-- ---------------------------------------------------------------------
-- 2) Tablas de staging (sin restricciones)
--    Spark escribe cada micro-batch aqui por JDBC y despues se hace
--    INSERT ... ON CONFLICT ... DO UPDATE hacia la tabla final.
-- ---------------------------------------------------------------------
CREATE UNLOGGED TABLE IF NOT EXISTS stg_songs (
    song_id INTEGER, title VARCHAR(200), artist VARCHAR(150),
    genre VARCHAR(50), duration_sec INTEGER
);

CREATE UNLOGGED TABLE IF NOT EXISTS stg_listening_events (
    event_id VARCHAR(36), event_type VARCHAR(10), user_id VARCHAR(10),
    subscription_plan VARCHAR(20), country VARCHAR(2), device VARCHAR(20),
    song_id INTEGER, listened_sec INTEGER, event_time TIMESTAMP
);

CREATE UNLOGGED TABLE IF NOT EXISTS stg_genre_minute_stats (
    window_start TIMESTAMP, window_end TIMESTAMP, genre VARCHAR(50),
    plays BIGINT, skips BIGINT, likes BIGINT, unique_listeners BIGINT,
    total_listened_sec BIGINT, avg_listened_sec DOUBLE PRECISION,
    skip_rate DOUBLE PRECISION
);

CREATE UNLOGGED TABLE IF NOT EXISTS stg_song_minute_stats (
    window_start TIMESTAMP, window_end TIMESTAMP, song_id INTEGER,
    title VARCHAR(200), artist VARCHAR(150),
    plays BIGINT, skips BIGINT, likes BIGINT, total_listened_sec BIGINT
);
