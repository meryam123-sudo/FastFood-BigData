import os
import json
import socket
import subprocess
from pathlib import Path

import pandas as pd
import streamlit as st


@st.cache_data(ttl=10)
def charger_services():

    if os.getenv("DASHBOARD_DOCKER") == "true":

        services = {
            "kafka": 29092,
            "spark-master": 7077,
            "spark-worker-1": 8081,
            "spark-worker-2": 8081,
            "minio": 9000,
            "jupyter": 8888
        }

        resultats = []

        for service, port in services.items():

            try:
                with socket.create_connection(
                    (service, port), timeout=2
                ):
                    etat = "running"
                    statut = "Port accessible"

            except OSError:
                etat = "unreachable"
                statut = "Port inaccessible"

            resultats.append({
                "Service": service,
                "Etat": etat,
                "Statut": statut
            })

        return pd.DataFrame(resultats)

    racine = Path(__file__).resolve().parent.parent

    resultat = subprocess.run(
        ["docker", "compose", "ps", "-a", "--format", "json"],
        cwd=racine,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=15,
        check=True
    )

    contenu = resultat.stdout.strip()

    if not contenu:
        return pd.DataFrame(
            columns=["Service", "Etat", "Statut"]
        )

    try:
        services = json.loads(contenu)

        if isinstance(services, dict):
            services = [services]

    except json.JSONDecodeError:
        services = [
            json.loads(ligne)
            for ligne in contenu.splitlines()
            if ligne.strip()
        ]

    return pd.DataFrame([
        {
            "Service": s.get("Service", ""),
            "Etat": s.get("State", ""),
            "Statut": s.get("Status", "")
        }
        for s in services
    ])
