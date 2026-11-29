"""
Consumer - Music Streaming Service
PySpark Structured Streaming: Kafka -> transformaciones/ventanas -> PostgreSQL (upsert)

Corre 3 consultas de streaming en paralelo:
  1. events_query : guarda cada evento en listening_events y la dimension songs
  2. genre_query  : ventana de 1 min por genero  -> genre_minute_stats
  3. song_query   : ventana de 1 min por cancion -> song_minute_stats

Uso (dentro del contenedor de Spark, desde cualquier carpeta):
    python3 music_consumer.py
No depende de spark_utils.py: crea su propia SparkSession.
Variables de entorno (o archivo .env junto a este script): ver .env.example
"""
import os
import shutil
from pathlib import Path

import psycopg2
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# Carpeta donde esta este script (las rutas por defecto son relativas a ella,
# asi funciona sin importar donde este el repo o el contenedor)
BASE_DIR = Path(__file__).resolve().parent


# ---------------------------------------------------------------------------
# 1) Configuracion y credenciales (nunca escritas en el codigo)
# ---------------------------------------------------------------------------
def load_env_file(path):
    """Carga KEY=VALUE de un archivo .env a os.environ (sin sobrescribir)."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


load_env_file(BASE_DIR / ".env")
load_env_file(Path.cwd() / ".env")

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9093")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "music-events")
PG_HOST = os.getenv("PG_HOST", "postgres-iteso1")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "musicdb")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.environ["PG_PASSWORD"]  # obligatorio: falla si no esta definido
# Conectores: Spark los descarga de Maven la primera vez (igual que el de Kafka en el Lab08)
KAFKA_PACKAGE = os.getenv("KAFKA_PACKAGE", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3")
PG_PACKAGE = os.getenv("PG_PACKAGE", "org.postgresql:postgresql:42.7.15")
PG_JAR = os.getenv("PG_JAR", "")  # opcional: ruta a un .jar local en vez de descargarlo
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", str(BASE_DIR / "checkpoints"))
RESET_CHECKPOINTS = os.getenv("RESET_CHECKPOINTS", "0") == "1"
TRIGGER = os.getenv("TRIGGER", "10 seconds")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {"user": PG_USER, "password": PG_PASSWORD, "driver": "org.postgresql.Driver"}


# ---------------------------------------------------------------------------
# 2) Upsert: JDBC -> tabla staging -> INSERT ... ON CONFLICT ... DO UPDATE
# ---------------------------------------------------------------------------
def run_sql(sql):
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB,
                            user=PG_USER, password=PG_PASSWORD)
    try:
        with conn, conn.cursor() as cur:  # commit automatico al salir del with
            cur.execute(sql)
            return cur.rowcount
    finally:
        conn.close()


def upsert(df, staging_table, upsert_sql):
    """Escribe el micro-batch en la tabla staging (JDBC data source) y luego
    mueve los datos a la tabla final con un upsert de PostgreSQL."""
    (df.write
       .format("jdbc")
       .option("url", JDBC_URL)
       .option("dbtable", staging_table)
       .option("user", PG_USER)
       .option("password", PG_PASSWORD)
       .option("driver", "org.postgresql.Driver")
       .option("truncate", "true")   # vacia la staging sin borrar su definicion
       .mode("overwrite")
       .save())
    return run_sql(upsert_sql)


UPSERT_SONGS = """
INSERT INTO songs (song_id, title, artist, genre, duration_sec, last_seen_at)
SELECT song_id, title, artist, genre, duration_sec, now() FROM stg_songs
ON CONFLICT (song_id) DO UPDATE SET
    title        = EXCLUDED.title,
    artist       = EXCLUDED.artist,
    genre        = EXCLUDED.genre,
    duration_sec = EXCLUDED.duration_sec,
    last_seen_at = now();
"""

# Un evento nunca cambia: si llega repetido (re-proceso), se ignora.
UPSERT_EVENTS = """
INSERT INTO listening_events (event_id, event_type, user_id, subscription_plan,
                              country, device, song_id, listened_sec, event_time)
SELECT event_id::uuid, event_type, user_id, subscription_plan,
       country, device, song_id, listened_sec, event_time
FROM stg_listening_events
ON CONFLICT (event_id) DO NOTHING;
"""

# En outputMode("update") Spark manda el valor acumulado actual de la ventana,
# por eso se reemplazan los contadores.
UPSERT_GENRE = """
INSERT INTO genre_minute_stats (window_start, window_end, genre, plays, skips, likes,
                                unique_listeners, total_listened_sec, avg_listened_sec,
                                skip_rate, updated_at)
SELECT window_start, window_end, genre, plays, skips, likes,
       unique_listeners, total_listened_sec, avg_listened_sec, skip_rate, now()
FROM stg_genre_minute_stats
ON CONFLICT (window_start, genre) DO UPDATE SET
    window_end         = EXCLUDED.window_end,
    plays              = EXCLUDED.plays,
    skips              = EXCLUDED.skips,
    likes              = EXCLUDED.likes,
    unique_listeners   = EXCLUDED.unique_listeners,
    total_listened_sec = EXCLUDED.total_listened_sec,
    avg_listened_sec   = EXCLUDED.avg_listened_sec,
    skip_rate          = EXCLUDED.skip_rate,
    updated_at         = now();
"""

UPSERT_SONG_STATS = """
INSERT INTO song_minute_stats (window_start, window_end, song_id, title, artist,
                               plays, skips, likes, total_listened_sec, updated_at)
SELECT window_start, window_end, song_id, title, artist,
       plays, skips, likes, total_listened_sec, now()
FROM stg_song_minute_stats
ON CONFLICT (window_start, song_id) DO UPDATE SET
    window_end         = EXCLUDED.window_end,
    plays              = EXCLUDED.plays,
    skips              = EXCLUDED.skips,
    likes              = EXCLUDED.likes,
    total_listened_sec = EXCLUDED.total_listened_sec,
    updated_at         = now();
"""


def write_events(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.persist()
    songs = (batch_df
             .select("song_id", F.col("song_title").alias("title"), "artist", "genre",
                     F.col("song_duration_sec").alias("duration_sec"))
             .dropDuplicates(["song_id"]))
    events = (batch_df
              .select("event_id", "event_type", "user_id", "subscription_plan",
                      "country", "device", "song_id", "listened_sec", "event_time")
              .dropDuplicates(["event_id"]))
    # Primero songs (por la llave foranea), luego events
    n_songs = upsert(songs, "stg_songs", UPSERT_SONGS)
    n_events = upsert(events, "stg_listening_events", UPSERT_EVENTS)
    batch_df.unpersist()
    print(f"[events] batch {batch_id}: {n_events} eventos nuevos, {n_songs} canciones upsert")


def write_genre_stats(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    n = upsert(batch_df, "stg_genre_minute_stats", UPSERT_GENRE)
    print(f"[genre] batch {batch_id}: {n} ventanas upsert")


def write_song_stats(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    n = upsert(batch_df, "stg_song_minute_stats", UPSERT_SONG_STATS)
    print(f"[song] batch {batch_id}: {n} ventanas upsert")


# ---------------------------------------------------------------------------
# 3) SparkSession con el conector de Kafka y el driver de PostgreSQL
# ---------------------------------------------------------------------------
builder = (SparkSession.builder
           .appName("Music Streaming - Consumer")
           .master(os.getenv("SPARK_MASTER", "local[*]")))
if PG_JAR:
    builder = (builder.config("spark.jars.packages", KAFKA_PACKAGE)
                      .config("spark.jars", PG_JAR))
else:
    builder = builder.config("spark.jars.packages", f"{KAFKA_PACKAGE},{PG_PACKAGE}")
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "4")

if RESET_CHECKPOINTS and Path(CHECKPOINT_DIR).exists():
    shutil.rmtree(CHECKPOINT_DIR)
    print(f"Checkpoints borrados: {CHECKPOINT_DIR}")


# ---------------------------------------------------------------------------
# 4) Fuente: Kafka
# ---------------------------------------------------------------------------
event_schema = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("subscription_plan", StringType()),
    StructField("country", StringType()),
    StructField("device", StringType()),
    StructField("song_id", IntegerType()),
    StructField("song_title", StringType()),
    StructField("artist", StringType()),
    StructField("genre", StringType()),
    StructField("song_duration_sec", IntegerType()),
    StructField("listened_sec", IntegerType()),
    StructField("event_time", StringType()),
])

kafka_df = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load())

# ---------------------------------------------------------------------------
# 5) Transformaciones: parseo JSON, tipos, limpieza y columnas derivadas
# ---------------------------------------------------------------------------
events_df = (kafka_df
             .select(F.from_json(F.col("value").cast("string"), event_schema).alias("e"),
                     F.col("timestamp").alias("kafka_ts"))
             .select("e.*", "kafka_ts")
             .withColumn("event_time", F.to_timestamp("event_time"))
             # Descartar mensajes invalidos o incompletos
             .filter(F.col("event_id").isNotNull())
             .filter(F.col("event_time").isNotNull())
             .filter(F.col("event_type").isin("play", "skip", "like"))
             .filter(F.col("listened_sec") >= 0)
             # Columnas derivadas
             .withColumn("is_play", (F.col("event_type") == "play").cast("int"))
             .withColumn("is_skip", (F.col("event_type") == "skip").cast("int"))
             .withColumn("is_like", (F.col("event_type") == "like").cast("int")))

# Event time + watermark: se aceptan eventos hasta 2 minutos tarde
windowed = events_df.withWatermark("event_time", "2 minutes")

genre_stats = (windowed
               .groupBy(F.window("event_time", "1 minute"), "genre")
               .agg(F.sum("is_play").alias("plays"),
                    F.sum("is_skip").alias("skips"),
                    F.sum("is_like").alias("likes"),
                    F.approx_count_distinct("user_id").alias("unique_listeners"),
                    F.sum("listened_sec").alias("total_listened_sec"),
                    F.avg("listened_sec").alias("avg_listened_sec"),
                    F.count("*").alias("total_events"))
               .select(F.col("window.start").alias("window_start"),
                       F.col("window.end").alias("window_end"),
                       "genre", "plays", "skips", "likes", "unique_listeners",
                       "total_listened_sec",
                       F.round("avg_listened_sec", 2).alias("avg_listened_sec"),
                       F.round(F.col("skips") / F.col("total_events"), 4).alias("skip_rate")))

song_stats = (windowed
              .groupBy(F.window("event_time", "1 minute"),
                       "song_id", F.col("song_title").alias("title"), "artist")
              .agg(F.sum("is_play").alias("plays"),
                   F.sum("is_skip").alias("skips"),
                   F.sum("is_like").alias("likes"),
                   F.sum("listened_sec").alias("total_listened_sec"))
              .select(F.col("window.start").alias("window_start"),
                      F.col("window.end").alias("window_end"),
                      "song_id", "title", "artist",
                      "plays", "skips", "likes", "total_listened_sec"))

# ---------------------------------------------------------------------------
# 6) Sinks: foreachBatch -> PostgreSQL
# ---------------------------------------------------------------------------
events_query = (events_df.writeStream
                .queryName("events_to_postgres")
                .outputMode("append")
                .foreachBatch(write_events)
                .trigger(processingTime=TRIGGER)
                .option("checkpointLocation", f"{CHECKPOINT_DIR}/events")
                .start())

genre_query = (genre_stats.writeStream
               .queryName("genre_stats_to_postgres")
               .outputMode("update")
               .foreachBatch(write_genre_stats)
               .trigger(processingTime=TRIGGER)
               .option("checkpointLocation", f"{CHECKPOINT_DIR}/genre_stats")
               .start())

song_query = (song_stats.writeStream
              .queryName("song_stats_to_postgres")
              .outputMode("update")
              .foreachBatch(write_song_stats)
              .trigger(processingTime=TRIGGER)
              .option("checkpointLocation", f"{CHECKPOINT_DIR}/song_stats")
              .start())

print("Consumer corriendo. Ctrl+C para detener.")
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("Deteniendo...")
finally:
    # Detener primero las consultas y despues la sesion (evita el error del Lab08)
    for q in spark.streams.active:
        q.stop()
    spark.stop()
