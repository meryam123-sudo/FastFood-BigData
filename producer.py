
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

VILLES = ["Casablanca", "Rabat", "Marrakech", "Tanger"]
STATUTS = ["CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"]


def generer_commandes(n):
    random.seed(42)

    dossier = Path("data")
    dossier.mkdir(exist_ok=True)

    fichier = dossier / "orders_history.jsonl"
    date_depart = datetime(2026, 11, 1, tzinfo=timezone.utc)

    with fichier.open("w", encoding="utf-8") as f:
        for i in range(1, n + 1):
            ville = random.choice(VILLES)
            code_ville = {
                "Casablanca": "CAS",
                "Rabat": "RAB",
                "Marrakech": "MAR",
                "Tanger": "TAN"
            }[ville]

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
                "distance_km": round(random.uniform(0.5, 12), 2),
                "courier_id": f"L-{code_ville}-{random.randint(1, 50):02d}",
                "event_time": (
                    date_depart + timedelta(
                        seconds=random.randint(0, 30 * 24 * 3600)
                    )
                ).isoformat().replace("+00:00", "Z")
            }

            f.write(json.dumps(commande, ensure_ascii=False) + "\n")

    print(f"{n} commandes générées avec succès !")
    print(f"Fichier créé : {fichier}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file"], required=True)
    parser.add_argument("--n", type=int, default=50000)

    args = parser.parse_args()

    if args.n <= 0:
        parser.error("--n doit être supérieur à zéro")

    generer_commandes(args.n)
