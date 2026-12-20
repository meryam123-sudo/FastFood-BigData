from pathlib import Path
import math

import pandas as pd
import streamlit as st
import networkx as nx
import plotly.graph_objects as go

from data_loader import charger_historique


@st.cache_data(ttl=60)
def charger_restaurants():
    racine = Path(__file__).resolve().parent.parent

    fichiers = list(racine.rglob("restaurants.json"))

    if not fichiers:
        raise FileNotFoundError("restaurants.json introuvable")

    try:
        return pd.read_json(fichiers[0])
    except ValueError:
        return pd.read_json(fichiers[0], lines=True)


@st.cache_data(ttl=60)
def charger_relations():
    commandes = charger_historique()

    commandes = commandes[
        commandes["status"] == "DELIVERED"
    ].copy()

    restaurants = charger_restaurants()

    return commandes.merge(
        restaurants[["restaurant_id", "name", "category"]],
        on="restaurant_id",
        how="inner"
    )


def recommander(client):
    relations = charger_relations()
    restaurants = charger_restaurants()

    visites = relations[
        relations["customer_id"] == client
    ]

    preferences = (
        visites.groupby("category")
        .size()
        .reset_index(name="score")
        .sort_values("score", ascending=False)
    )

    recommandations = restaurants.merge(
        preferences,
        on="category",
        how="inner"
    )

    recommandations = recommandations[
        ~recommandations["restaurant_id"].isin(
            visites["restaurant_id"]
        )
    ]

    recommandations = recommandations.sort_values(
        ["score", "restaurant_id"],
        ascending=[False, True]
    ).head(10)

    return visites, preferences, recommandations


def dessiner_graphe(client, visites, recommandations):
    G = nx.Graph()

    G.add_node(client, type="Client")

    for _, r in visites.drop_duplicates("restaurant_id").iterrows():
        identifiant = r["restaurant_id"]
        G.add_node(identifiant, type="Visite")
        G.add_edge(client, identifiant)

    for _, r in recommandations.iterrows():
        identifiant = r["restaurant_id"]
        G.add_node(identifiant, type="Recommande")
        G.add_edge(client, identifiant)

    positions = {client: (0, 0)}

    autres = [n for n in G.nodes if n != client]

    for i, n in enumerate(autres):
        angle = 2 * math.pi * i / len(autres)
        positions[n] = (
            math.cos(angle),
            math.sin(angle)
        )

    edge_x, edge_y = [], []

    for a, b in G.edges:
        x0, y0 = positions[a]
        x1, y1 = positions[b]

        edge_x.extend([x0, x1, None])
        edge_y.extend([y0, y1, None])

    fig = go.Figure()

    fig.add_trace(go.Scatter(
        x=edge_x,
        y=edge_y,
        mode="lines",
        line=dict(width=1.5, color="#CBD5E1"),
        hoverinfo="none",
        showlegend=False
    ))

    styles = {
        "Client": ("#F97316", 38),
        "Visite": ("#2563EB", 23),
        "Recommande": ("#10B981", 23)
    }

    for type_noeud, (couleur, taille) in styles.items():
        noeuds = [
            n for n in G.nodes
            if G.nodes[n]["type"] == type_noeud
        ]

        fig.add_trace(go.Scatter(
            x=[positions[n][0] for n in noeuds],
            y=[positions[n][1] for n in noeuds],
            text=noeuds,
            mode="markers+text",
            textposition="top center",
            name=type_noeud,
            marker=dict(
                size=taille,
                color=couleur,
                line=dict(width=2, color="white")
            )
        ))

    fig.update_layout(
        height=550,
        template="plotly_white",
        xaxis=dict(visible=False, range=[-1.3, 1.3]),
        yaxis=dict(
            visible=False,
            range=[-1.3, 1.3],
            scaleanchor="x"
        ),
        margin=dict(l=20, r=20, t=30, b=20),
        legend=dict(orientation="h")
    )

    return fig
