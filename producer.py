
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

VILLES = ["Casablanca", "Rabat", "Marrakech", "Tanger"]
STATUTS = ["CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"]

CODES_VILLES = {
    "Casablanca": "CAS",
    "Rabat": "RAB",
    "Marrakech": "MAR",
    "Tanger": "TAN"
}


# MODE FILE - Partie historique
def generer_commandes(n):
    random.seed(42)

    dossier = Path("data")
    dossier.mkdir(exist_ok=True)

    fichier = dossier / "orders_history.jsonl"
    date_depart = datetime(2026, 11, 1, tzinfo=timezone.utc)

    with fichier.open("w", encoding="utf-8") as f:
        for i in range(1, n + 1):
            ville = random.choice(VILLES)
            code_ville = CODES_VILLES[ville]

            commande = {
                "order_id": f"ORD-{i:07d}",
                "restaurant_id": f"R-{random.randint(1, 200):03d}",
                "customer_id": f"C-{random.randint(1, 10000):05d}",
                "city": ville,
                "status": random.choices(
                    STATUTS,
                    weights=[10, 10, 70, 10]
                )[0],
                "amount_mad": round(random.uniform(30, 350), 2),
                "items_count": random.randint(1, 8),
                "courier_id": f"L-{code_ville}-{random.randint(1, 50):02d}",
                "event_time": (
                    date_depart + timedelta(
                        seconds=random.randint(0, 30 * 24 * 3600)
                    )
                ).isoformat().replace("+00:00", "Z")
            }

            f.write(json.dumps(commande, ensure_ascii=False) + "\n")

    print(f"{n} commandes generees avec succes !")
    print(f"Fichier cree : {fichier}")


# MODE KAFKA - Structured Streaming
def generer_evenement():
    ville = random.choice(VILLES)
    code_ville = CODES_VILLES[ville]

    event_time = datetime.now(timezone.utc)

    # Environ 5 % des evenements arrivent en retard
    retard = random.random() < 0.05

    if retard:
        event_time -= timedelta(
            seconds=random.randint(60, 900)
        )

    commande = {
        "order_id": f"ORD-STREAM-{uuid.uuid4().hex}",
        "restaurant_id": f"R-{random.randint(1, 200):03d}",
        "customer_id": f"C-{random.randint(1, 10000):05d}",
        "city": ville,
        "status": random.choices(
            STATUTS,
            weights=[10, 10, 70, 10]
        )[0],
        "amount_mad": round(random.uniform(30, 350), 2),
        "items_count": random.randint(1, 8),
        "distance_km": round(random.uniform(0.5, 12), 2),
        "courier_id": f"L-{code_ville}-{random.randint(1, 50):02d}",
        "event_time": event_time.isoformat().replace("+00:00", "Z")
    }

    return commande, retard


def envoyer_kafka(rate, bootstrap):
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all"
    )

    print("Connexion Kafka reussie !")
    print("Topic : orders")
    print(f"Debit cible : {rate} evenements/seconde")
    print("Ctrl+C pour arreter le producteur.")

    compteur = 0
    precedent = None

    try:
        while True:
            debut = time.monotonic()

            # Environ 2 % de doublons
            if precedent is not None and random.random() < 0.02:
                commande = precedent.copy()
                type_evenement = "DOUBLON"
            else:
                commande, retard = generer_evenement()
                type_evenement = "RETARD" if retard else "NORMAL"

            producer.send(
                "orders",
                key=commande["order_id"],
                value=commande
            ).get(timeout=10)

            precedent = commande.copy()
            compteur += 1

            print(
                f"[{compteur}] [{type_evenement}] "
                f"{commande['order_id']} | "
                f"{commande['city']} | "
                f"{commande['status']} | "
                f"{commande['event_time']}"
            )

            duree = time.monotonic() - debut
            time.sleep(max(0, 1 / rate - duree))

    except KeyboardInterrupt:
        print("\nArret du producteur.")
        print(f"Total evenements envoyes : {compteur}")

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["file", "kafka"],
        required=True
    )

    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--rate", type=int, default=20)
    parser.add_argument("--bootstrap", default="localhost:9092")

    args = parser.parse_args()

    if args.n <= 0:
        parser.error("--n doit etre superieur a zero")

    if args.rate <= 0:
        parser.error("--rate doit etre superieur a zero")

    if args.mode == "file":
        generer_commandes(args.n)

    elif args.mode == "kafka":
        envoyer_kafka(args.rate, args.bootstrap)
