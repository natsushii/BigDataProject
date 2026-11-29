"""
Producer - Music Streaming Service
Genera eventos simulados de un servicio de musica (canciones reales,
usuarios y escuchas ficticios) (play, skip, like)
y los envia como JSON a un topic de Kafka.

Uso (dentro del contenedor del notebook de Spark):
    python3 music_producer.py --broker kafka:9093 --topic music-events --rate 5
    python3 music_producer.py --broker kafka:9093 --topic music-events --records 200 --rate 10
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

# ---------------------------------------------------------------------------
# Catalogo de canciones reales: (song_id, titulo, artista, genero, duracion_seg)
# Las duraciones son aproximadas (version de album).
# ---------------------------------------------------------------------------
SONGS = [
    # Grimes
    (1, "Oblivion", "Grimes", "Electropop", 251),
    (2, "Genesis", "Grimes", "Electropop", 255),
    (3, "Kill V. Maim", "Grimes", "Electropop", 246),
    (4, "Flesh without Blood", "Grimes", "Electropop", 264),
    (5, "Realiti", "Grimes", "Electropop", 305),
    # Gorillaz
    (6, "Feel Good Inc.", "Gorillaz", "Alternative", 221),
    (7, "Clint Eastwood", "Gorillaz", "Alternative", 341),
    (8, "DARE", "Gorillaz", "Alternative", 244),
    (9, "On Melancholy Hill", "Gorillaz", "Alternative", 233),
    (10, "Humility", "Gorillaz", "Alternative", 203),
    # BTS
    (11, "Dynamite", "BTS", "K-pop", 199),
    (12, "Butter", "BTS", "K-pop", 164),
    (13, "Spring Day", "BTS", "K-pop", 274),
    (14, "DNA", "BTS", "K-pop", 223),
    (15, "Boy With Luv", "BTS", "K-pop", 229),
    # Otros grupos de K-pop
    (16, "How You Like That", "BLACKPINK", "K-pop", 181),
    (17, "Super Shy", "NewJeans", "K-pop", 154),
    (18, "Hype Boy", "NewJeans", "K-pop", 179),
    (19, "God's Menu", "Stray Kids", "K-pop", 168),
    (20, "Fancy", "TWICE", "K-pop", 213),
    # Mitski
    (21, "Nobody", "Mitski", "Indie Rock", 193),
    (22, "Washing Machine Heart", "Mitski", "Indie Rock", 128),
    (23, "My Love Mine All Mine", "Mitski", "Indie Rock", 137),
    (24, "Your Best American Girl", "Mitski", "Indie Rock", 212),
    (25, "First Love / Late Spring", "Mitski", "Indie Rock", 233),
]

PLANS = ["Free", "Premium", "Student", "Family"]
PLAN_WEIGHTS = [0.45, 0.35, 0.12, 0.08]
DEVICES = ["mobile", "desktop", "web", "smart_speaker", "tv"]
DEVICE_WEIGHTS = [0.55, 0.15, 0.15, 0.10, 0.05]
COUNTRIES = ["MX", "US", "CO", "AR", "ES", "CL", "PE", "BR"]
EVENT_TYPES = ["play", "skip", "like"]
EVENT_WEIGHTS = [0.60, 0.28, 0.12]

NUM_USERS = 200


def build_users(n):
    """Crea un grupo fijo de usuarios para que los eventos sean coherentes
    (el mismo usuario siempre tiene el mismo plan y pais)."""
    users = []
    for i in range(1, n + 1):
        users.append({
            "user_id": f"U{i:04d}",
            "subscription_plan": random.choices(PLANS, PLAN_WEIGHTS)[0],
            "country": random.choice(COUNTRIES),
        })
    return users


def generate_event(users):
    user = random.choice(users)
    song_id, title, artist, genre, duration = random.choice(SONGS)
    event_type = random.choices(EVENT_TYPES, EVENT_WEIGHTS)[0]

    # Segundos escuchados coherentes con el tipo de evento
    if event_type == "play":
        listened = random.randint(int(duration * 0.5), duration)
    elif event_type == "skip":
        listened = random.randint(3, 30)
    else:  # like
        listened = random.randint(30, duration)

    # Tiempo del evento. ~5% de los eventos llegan "tarde" (10-60 s)
    # para demostrar el uso de watermarks en el consumer.
    event_time = datetime.now(timezone.utc)
    if random.random() < 0.05:
        event_time -= timedelta(seconds=random.randint(10, 60))

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": user["user_id"],
        "subscription_plan": user["subscription_plan"],
        "country": user["country"],
        "device": random.choices(DEVICES, DEVICE_WEIGHTS)[0],
        "song_id": song_id,
        "song_title": title,
        "artist": artist,
        "genre": genre,
        "song_duration_sec": duration,
        "listened_sec": listened,
        "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
    }


def main():
    parser = argparse.ArgumentParser(description="Music streaming Kafka producer")
    parser.add_argument("--broker", default="kafka:9093", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="music-events", help="Kafka topic")
    parser.add_argument("--records", type=int, default=0,
                        help="Numero de mensajes a enviar (0 = infinito)")
    parser.add_argument("--rate", type=float, default=5.0,
                        help="Mensajes por segundo")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    users = build_users(NUM_USERS)
    delay = 1.0 / args.rate if args.rate > 0 else 0
    sent = 0
    print(f"Enviando eventos a '{args.topic}' en {args.broker} "
          f"({args.rate} msg/s, records={args.records or 'infinito'}). Ctrl+C para parar.")
    try:
        while args.records == 0 or sent < args.records:
            event = generate_event(users)
            # La key es el user_id: todos los eventos de un usuario
            # caen en la misma particion y conservan su orden.
            producer.send(args.topic, key=event["user_id"], value=event)
            sent += 1
            if sent % 50 == 0:
                print(f"{sent} mensajes enviados. Ultimo: {event}")
            time.sleep(delay)
    except KeyboardInterrupt:
        print("Detenido por el usuario.")
    finally:
        producer.flush()
        producer.close()
        print(f"Total enviados: {sent}")


if __name__ == "__main__":
    main()
