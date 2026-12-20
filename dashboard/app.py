from pathlib import Path
from datetime import datetime

import streamlit as st
import pandas as pd
import plotly.express as px

from streamlit_autorefresh import st_autorefresh

from data_loader import (
    verifier_connexion,
    charger_historique,
    charger_streaming,
    charger_gold,
    charger_test_reprise,
    historique_delta,
    statistiques_stockage
)


st.set_page_config(
    page_title="FastFood Analytics",
    page_icon="🍔",
    layout="wide",
    initial_sidebar_state="expanded"
)

css = Path(__file__).with_name("style.css")

st.markdown(
    f"<style>{css.read_text(encoding='utf-8-sig')}</style>",
    unsafe_allow_html=True
)

ORANGE = "#F97316"

COLORS = [
    "#F97316",
    "#2563EB",
    "#10B981",
    "#8B5CF6",
    "#EF4444",
    "#F59E0B"
]


def nombre(value):
    return f"{value:,.0f}".replace(",", " ")


def argent(value):
    return nombre(value) + " MAD"


def hero(title, subtitle):
    st.markdown(
        f"""
        <div class="hero">
            <div class="hero-tag">FASTFOOD BIG DATA</div>
            <h1>{title}</h1>
            <p>{subtitle}</p>
        </div>
        """,
        unsafe_allow_html=True
    )


def graphique(fig):
    fig.update_layout(
        template="plotly_white",
        font=dict(family="Segoe UI", size=13),
        paper_bgcolor="white",
        plot_bgcolor="white",
        height=370, margin=dict(l=30, r=25, t=55, b=65),
        legend_title_text="", legend=dict(orientation="h", y=-0.18)
    )

    st.plotly_chart(fig, use_container_width=True)


def kpi_commandes(df):
    delivered = df[df["status"] == "DELIVERED"]

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Commandes / lignes", nombre(len(df)))
    c2.metric("Livraisons", nombre(len(delivered)))
    c3.metric("CA des livraisons", argent(delivered["amount_mad"].sum()))
    c4.metric(
        "Restaurants",
        nombre(df["restaurant_id"].nunique())
    )


def ca_par_ville(df):
    return (
        df[df["status"] == "DELIVERED"]
        .groupby("city", observed=True)["amount_mad"]
        .sum()
        .reset_index()
    )


# =====================================
# MENU LATERAL
# =====================================

with st.sidebar:

    st.title("🍔 FastFood")
    st.caption("BIG DATA ANALYTICS")

    st.divider()

    st.caption("ESPACE ANALYTIQUE")
    page = st.radio(
        "NAVIGATION",
        [
            "🏠 Accueil",
            "📊 Analyse historique",
            "⚡ Streaming",
            "🕸️ GraphFrames",
            "🚀 Performances Spark",
            "🖥️ Monitoring"
        ],
        label_visibility="collapsed"
    )

    st.divider()

    st.caption("ETAT DU SYSTEME")
    try:
        if verifier_connexion():
            st.success("MinIO connecté")
        else:
            st.error("MinIO indisponible")
    except Exception:
        st.error("Connexion MinIO impossible")

    if st.button("Actualiser les données"):
        st.cache_data.clear()
        st.rerun()

    st.divider()

    st.caption("Apache Kafka • Apache Spark")
    st.caption("MinIO • Delta Lake • GraphFrames")

    st.markdown("**Projet Ecosystème Big Data**")
    st.caption("Meryam & Niama")


# =====================================
# PAGE 1 : ACCUEIL
# =====================================

try:

    if page == "🏠 Accueil":

        hero(
            "Vue d'ensemble",
            "Analyse des commandes et performances du réseau FastFood."
        )

        df = charger_historique()

        st.caption("Source : Silver historique — MinIO")

        kpi_commandes(df)

        st.subheader("Performance commerciale")

        col1, col2 = st.columns(2)

        with col1:

            graphique(px.bar(
                ca_par_ville(df),
                x="city",
                y="amount_mad",
                color="city",
                title="Chiffre d'affaires par ville",
                color_discrete_sequence=COLORS,
                labels={
                    "city": "Ville",
                    "amount_mad": "CA (MAD)"
                }
            ))

        with col2:

            statuts = (
                df["status"]
                .value_counts()
                .rename_axis("status")
                .reset_index(name="nombre")
            )

            graphique(px.pie(
                statuts,
                names="status",
                values="nombre",
                hole=0.60,
                title="Répartition des commandes",
                color_discrete_sequence=COLORS
            ))

        st.subheader("Architecture du pipeline")

        a, b, c, d = st.columns(4)

        a.info("📨 Kafka\n\nIngestion")
        b.info("⚡ Spark\n\nTraitement")
        c.info("🗄️ MinIO\n\nStockage")
        d.info("📊 Streamlit\n\nVisualisation")

        st.subheader("Data Lake")

        stockage = statistiques_stockage()

        cols = st.columns(3)

        for col, (_, row) in zip(cols, stockage.iterrows()):
            col.metric(
                row["Couche"],
                nombre(row["Objets"]) + " objets",
                help=f'Taille du stockage : {row["Taille_MB"]} Mo'
            )


    # =====================================
    # PAGE 2 : ANALYSE HISTORIQUE
    # =====================================

    elif page == "📊 Analyse historique":

        hero(
            "Analyse historique",
            "Explorez les commandes historiques avec des filtres interactifs."
        )

        df = charger_historique().copy()

        df["event_time"] = pd.to_datetime(
            df["event_time"],
            errors="coerce"
        )

        c1, c2 = st.columns(2)

        villes = sorted(df["city"].dropna().unique().tolist())
        statuts = sorted(df["status"].dropna().unique().tolist())

        villes_selection = c1.multiselect(
            "Villes",
            villes,
            default=villes
        )

        statuts_selection = c2.multiselect(
            "Statuts",
            statuts,
            default=statuts
        )

        date_min = df["event_time"].min().date()
        date_max = df["event_time"].max().date()

        periode = st.date_input(
            "Periode des commandes",
            value=(date_min, date_max),
            min_value=date_min,
            max_value=date_max,
            format="DD/MM/YYYY"
        )

        if len(periode) != 2:
            st.info("Selectionnez une date de debut et de fin.")
            st.stop()

        debut, fin = periode

        df = df[
            df["city"].isin(villes_selection)
            & df["status"].isin(statuts_selection)
            & (df["event_time"].dt.date >= debut)
            & (df["event_time"].dt.date <= fin)
        ].copy()

        if df.empty:
            st.warning("Aucune commande pour les filtres selectionnes.")
            st.stop()

        kpi_commandes(df)

        c1, c2 = st.columns(2)

        with c1:

            graphique(px.bar(
                ca_par_ville(df),
                x="city",
                y="amount_mad",
                color="city",
                title="CA des livraisons par ville",
                color_discrete_sequence=COLORS
            ))

        with c2:

            distances = (
                df["distance_category"]
                .value_counts()
                .rename_axis("distance")
                .reset_index(name="nombre")
            )

            graphique(px.pie(
                distances,
                names="distance",
                values="nombre",
                hole=0.5,
                title="Catégories de distance",
                color_discrete_sequence=COLORS
            ))

        df["jour"] = df["event_time"].dt.date

        evolution = (
            df.groupby("jour")
            .size()
            .reset_index(name="commandes")
        )

        graphique(px.line(
            evolution,
            x="jour",
            y="commandes",
            markers=True,
            title="Evolution quotidienne des commandes",
            color_discrete_sequence=[ORANGE]
        ))

        st.subheader("Restaurants les plus sollicités")

        top = (
            df[df["status"] == "DELIVERED"]
            .groupby("restaurant_id")
            .size()
            .nlargest(10)
            .reset_index(name="livraisons")
        )

        graphique(px.bar(
            top.sort_values("livraisons"),
            x="livraisons",
            y="restaurant_id",
            orientation="h",
            title="Top 10 restaurants — commandes livrées",
            color_discrete_sequence=[ORANGE]
        ))

        st.subheader("Données détaillées")

        st.dataframe(
            df.head(500),
            use_container_width=True,
            hide_index=True
        )

        st.download_button(
            "Télécharger les données filtrées",
            df.to_csv(index=False).encode("utf-8-sig"),
            "commandes_filtrees.csv",
            "text/csv"
        )


    # =====================================
    # PAGE 3 : STREAMING
    # =====================================

    elif page == "⚡ Streaming":

        from data_loader import (
            charger_streaming_live,
            charger_gold_live
        )

        hero(
            "Streaming Analytics",
            "Suivi des commandes Kafka et Spark en temps reel."
        )

        mode = st.radio(
            "Source des donnees",
            ["Temps reel", "Historique"],
            horizontal=True
        )

        if mode == "Temps reel":

            if st.checkbox(
                "Actualisation automatique toutes les 30 secondes",
                value=True
            ):
                st_autorefresh(
                    interval=30000,
                    key="live_refresh"
                )

            df = charger_streaming_live().copy()
            gold = charger_gold_live().copy()

            st.success("Source : Silver Live et Gold Live")

        else:

            df = charger_streaming().copy()
            gold = charger_gold().copy()

            st.info("Consultation des anciennes donnees.")

        st.caption(
            "Derniere consultation : "
            + datetime.now().strftime("%H:%M:%S")
        )

        df["event_time"] = pd.to_datetime(
            df["event_time"],
            errors="coerce",
            utc=True
        )

        kpi_commandes(df)

        st.write(
            "Dernier evenement enregistre :",
            df["event_time"].max()
        )

        c1, c2 = st.columns(2)

        with c1:

            commandes = (
                df.groupby("city", observed=True)
                .size()
                .reset_index(name="commandes")
            )

            graphique(px.bar(
                commandes,
                x="city",
                y="commandes",
                color="city",
                title="Commandes par ville",
                color_discrete_sequence=COLORS
            ))

        with c2:

            statuts = (
                df.groupby("status", observed=True)
                .size()
                .reset_index(name="nombre")
            )

            graphique(px.pie(
                statuts,
                names="status",
                values="nombre",
                hole=0.55,
                title="Statuts des commandes",
                color_discrete_sequence=COLORS
            ))

        st.subheader("Evolution des commandes")

        evolution = (
            df.assign(
                minute=df["event_time"].dt.floor("min")
            )
            .groupby("minute")
            .size()
            .reset_index(name="commandes")
        )

        graphique(px.line(
            evolution,
            x="minute",
            y="commandes",
            markers=True,
            color_discrete_sequence=[ORANGE]
        ))

        st.subheader("Chiffre d'affaires provisoire")

        graphique(px.bar(
            ca_par_ville(df),
            x="city",
            y="amount_mad",
            color="city",
            color_discrete_sequence=COLORS
        ))

        st.caption(
            "Indicateurs provisoires calcules depuis Silver."
        )

        st.subheader("Indicateurs Gold - Delta Lake")

        if gold.empty:

            st.info("En attente des fenetres finalisees.")

        else:

            gold = gold.sort_values("window_start")

            c1, c2 = st.columns(2)

            c1.metric(
                "Commandes agregees",
                nombre(gold["nb_commandes"].sum())
            )

            c2.metric(
                "CA agrege",
                argent(gold["ca_total"].sum())
            )

            graphique(px.bar(
                gold,
                x="window_start",
                y="ca_total",
                color="city",
                barmode="group",
                title="CA par fenetre et ville",
                color_discrete_sequence=COLORS
            ))

            st.dataframe(
                gold,
                hide_index=True,
                use_container_width=True
            )

        st.caption(
            "Fenetres de 10 minutes - Watermark de 10 minutes."
        )

        st.subheader("Dernieres commandes recues")

        st.dataframe(
            df.sort_values(
                "event_time",
                ascending=False
            )[[
                "order_id",
                "city",
                "status",
                "amount_mad",
                "event_time"
            ]].head(30),
            hide_index=True,
            use_container_width=True
        )


    elif page == "🕸️ GraphFrames":

        hero(
            "Analyse des graphes",
            "Relations entre les clients et les restaurants."
        )

        st.caption(
            "Résultats du notebook GraphFrames — "
            "calculs historiques sur les commandes DELIVERED."
        )

        c1, c2, c3, c4 = st.columns(4)

        c1.metric("Clients", "9 666")
        c2.metric("Restaurants", "200")
        c3.metric("Sommets", "9 866")
        c4.metric("Arêtes", "34 756")

        pagerank = pd.DataFrame({
            "restaurant": [
                "R-098", "R-031", "R-022", "R-162", "R-180",
                "R-044", "R-037", "R-144", "R-200", "R-060"
            ],
            "score": [
                27.69256, 27.46433, 27.12075, 27.10655,
                27.08393, 27.04416, 27.01545, 26.91993,
                26.70589, 26.69724
            ]
        })

        graphique(px.bar(
            pagerank.sort_values("score"),
            x="score",
            y="restaurant",
            orientation="h",
            title="Top 10 restaurants selon PageRank",
            color="score",
            color_continuous_scale="Oranges"
        ))

        c1, c2, c3 = st.columns(3)

        c1.metric("Composantes connexes", "1")
        c2.metric("Plus grande composante", "9 866")
        c3.metric("Motifs identifiés", "11 771")

        revenus = pd.DataFrame({
            "restaurant": [
                "R-173", "R-098", "R-022", "R-059", "R-063",
                "R-004", "R-060", "R-044", "R-035", "R-180"
            ],
            "ca": [
                40683.79, 40275.38, 39226.23, 38707.25,
                38538.97, 38336.73, 38210.99, 38133.97,
                37408.08, 37347.65
            ]
        })

        graphique(px.bar(
            revenus,
            x="restaurant",
            y="ca",
            title="Chiffre d'affaires — AggregateMessages",
            color_discrete_sequence=[ORANGE]
        ))

        st.success(
            "AggregateMessages et groupBy : "
            "aucune différence selon le test réalisé."
        )

        st.info(
            "PageRank : resetProbability = 0.15, maxIter = 10."
        )

        st.subheader("Recommandations")

        st.write(
            "Le notebook recommande des restaurants non encore "
            "visités, appartenant aux catégories préférées du client."
        )

        st.caption(
            "Le calcul personnalisé des recommandations "
            "reste effectué dans le notebook GraphFrames."
        )


    # =====================================
    # PAGE 5 : PERFORMANCES SPARK
    # =====================================

    elif page == "🚀 Performances Spark":

        hero(
            "Performances Spark",
            "Comparaison des techniques de traitement distribué."
        )

        st.caption("Mesures enregistrées lors des tests Spark SQL.")

        c1, c2, c3 = st.columns(3)

        c1.metric("DataFrame vs RDD", "2.35x")
        c2.metric("Native vs UDF", "2.60x")
        c3.metric("Différences de résultats", "0")

        benchmark = pd.DataFrame({
            "Technique": [
                "RDD",
                "DataFrame",
                "UDF Python",
                "Fonction native"
            ],
            "Temps": [1.106, 0.470, 1.025, 0.394],
            "Comparaison": [
                "RDD / DataFrame",
                "RDD / DataFrame",
                "UDF / Native",
                "UDF / Native"
            ]
        })

        graphique(px.bar(
            benchmark,
            x="Technique",
            y="Temps",
            color="Comparaison",
            text_auto=".3f",
            title="Temps moyens d'exécution (secondes)",
            color_discrete_sequence=COLORS
        ))

        st.dataframe(
            benchmark,
            use_container_width=True,
            hide_index=True
        )

        st.subheader("Traitement distribué")

        workers = pd.DataFrame({
            "Worker": ["Worker 1", "Worker 2"],
            "Elements": [50000, 50000]
        })

        graphique(px.bar(
            workers,
            x="Worker",
            y="Elements",
            title="Répartition du test de 100 000 éléments",
            color_discrete_sequence=[ORANGE]
        ))

        st.success(
            "Test distribué validé sur deux workers Spark."
        )


    # =====================================
    # PAGE 6 : MONITORING
    # =====================================

    elif page == "🖥️ Monitoring":

        hero(
            "Monitoring Big Data",
            "Stockage, infrastructure et validation de la fiabilité."
        )

        stockage = statistiques_stockage()

        c1, c2, c3 = st.columns(3)

        c1.metric("Objets MinIO", nombre(stockage["Objets"].sum()))
        c2.metric("Stockage", f'{stockage["Taille_MB"].sum():.2f} Mo')
        c3.metric("Connexion MinIO", "OK")

        c1, c2 = st.columns(2)

        with c1:

            graphique(px.bar(
                stockage,
                x="Couche",
                y="Objets",
                color="Couche",
                title="Nombre d'objets par couche",
                color_discrete_map={
                    "Bronze": "#B77945",
                    "Silver": "#94A3B8",
                    "Gold": "#EAB308"
                }
            ))

        with c2:

            graphique(px.pie(
                stockage,
                names="Couche",
                values="Taille_MB",
                hole=0.55,
                title="Répartition du stockage",
                color_discrete_map={
                    "Bronze": "#B77945",
                    "Silver": "#94A3B8",
                    "Gold": "#EAB308"
                }
            ))

        st.subheader("Historique Delta Lake")

        history = historique_delta().copy()

        if "timestamp" in history.columns:
            history["timestamp"] = pd.to_datetime(
                history["timestamp"],
                unit="ms",
                utc=True,
                errors="coerce"
            ).dt.strftime("%d/%m/%Y %H:%M:%S UTC")

        colonnes = [
            c for c in [
                "version", "timestamp", "operation"
            ] if c in history.columns
        ]

        st.dataframe(
            history[colonnes],
            use_container_width=True,
            hide_index=True
        )

        st.subheader("Etat des services - Docker ou accessibilite reseau")

        from monitoring import charger_services

        if st.checkbox("Actualisation du monitoring toutes les 10 secondes"):
            st_autorefresh(
                interval=10000,
                key="monitoring_refresh"
            )

        try:
            services = charger_services()

            actifs = services["Etat"].eq("running").sum()

            c1, c2, c3 = st.columns(3)

            c1.metric("Services detectes", len(services))
            c2.metric("Services actifs", int(actifs))
            c3.metric("Services non actifs", len(services) - int(actifs))

            for _, service in services.iterrows():

                if service["Etat"] == "running":
                    st.success(
                        service["Service"] + " : " + service["Statut"]
                    )
                else:
                    st.warning(
                        service["Service"] + " : " + service["Etat"]
                    )

            st.dataframe(
                services,
                hide_index=True,
                use_container_width=True
            )

        except Exception as erreur:
            st.warning("Monitoring Docker indisponible : " + str(erreur))

        st.subheader("Configuration Kafka et Spark")

        st.caption("Dernière configuration vérifiée, pas un contrôle en direct.")

        c1, c2, c3 = st.columns(3)

        c1.metric("Partitions Kafka", "3")
        c2.metric("Workers Spark", "2")
        c3.metric("Cœurs Spark", "4")

        st.subheader("Test de reprise après interruption")

        reprise = charger_test_reprise()

        doublons = reprise.duplicated(
            subset=["order_id", "status"]
        ).sum()

        c1, c2, c3, c4 = st.columns(4)

        c1.metric("Interruption testée", "120 s")
        c2.metric("Événements à la reprise", "7 178")
        c3.metric("Lignes du test", nombre(len(reprise)))
        c4.metric("Doublons", nombre(doublons))

        st.info(
            "Le test utilise un checkpoint indépendant. "
            "La continuité des offsets a été vérifiée lors du test."
        )

        st.subheader("Test Watermark")

        c1, c2, c3 = st.columns(3)

        c1.metric("Watermark", "10 min")
        c2.metric("Retard testé", "15 min")
        c3.metric("Événement rejeté", "1")

        st.caption("Test contrôlé effectué avec une source JSON.")

        st.subheader("Interfaces techniques")

        c1, c2, c3 = st.columns(3)

        c1.link_button("Spark Master", "http://localhost:8080")
        c2.link_button("Console MinIO", "http://localhost:9001")
        c3.link_button("Jupyter Notebook", "http://localhost:8888")


except Exception as error:

    st.error("Impossible de charger cette page.")
    st.exception(error)

