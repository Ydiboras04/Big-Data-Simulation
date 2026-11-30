import streamlit as st
import pandas as pd
from pymongo import MongoClient

# TP 13 - Travail demandé : version enrichie de dashboard.py
#   1. nombre total d'alertes
#   2. température maximale
#   3. humidité moyenne
#   4. température moyenne par zone
#   5. tableau des capteurs critiques
#   6. graphique des dernières mesures
#
# Lancement : streamlit run scripts/dashboard_complet.py

SEUIL_ALERTE = 35
SEUIL_CRITIQUE = 40

st.set_page_config(
    page_title="Big Data IoT",
    layout="wide"
)

st.title(
    "Dashboard de surveillance des capteurs"
)


# Une seule connexion MongoDB, gardée entre les rafraîchissements
# (sinon Streamlit en recrée une à chaque réexécution du script).
@st.cache_resource
def get_db():
    return MongoClient("mongodb://localhost:27017")["bigdata"]


db = get_db()


@st.fragment(run_every="2s")
def dashboard():

    latest = list(
        db["capteurs_latest"].find({}, {"_id": 0})
    )

    historique = list(
        db["mesures"]
        .find({}, {"_id": 0})
        .sort("_id", -1)
        .limit(100)
    )

    if not latest:
        st.info("Aucune donnee disponible.")
        return

    df = pd.DataFrame(latest).sort_values("capteur_id")

    # 1. Nombre total d'alertes : toutes les mesures de l'historique
    #    au-dessus du seuil (et pas seulement l'état actuel).
    total_alertes = db["mesures"].count_documents(
        {"temperature": {"$gt": SEUIL_ALERTE}}
    )
    total_mesures = db["mesures"].estimated_document_count()

    # 2. Température maximale jamais mesurée (calculée par MongoDB).
    record = list(
        db["mesures"]
        .find({"temperature": {"$ne": None}}, {"_id": 0})
        .sort("temperature", -1)
        .limit(1)
    )

    # --- Indicateurs -------------------------------------------------
    c1, c2, c3 = st.columns(3)
    c1.metric("Nombre de capteurs", len(df))
    c2.metric(
        "Temperature moyenne (actuelle)",
        f"{df['temperature'].mean():.2f} °C"
    )
    c3.metric(
        "Capteurs en alerte (actuel)",
        int((df["temperature"] > SEUIL_ALERTE).sum())
    )

    c4, c5, c6 = st.columns(3)
    c4.metric(
        "Total alertes (historique)",
        total_alertes,
        help=f"Mesures > {SEUIL_ALERTE} °C sur {total_mesures} mesures"
    )
    if record:
        c5.metric(
            "Temperature maximale",
            f"{record[0]['temperature']:.2f} °C",
            help=f"Capteur {record[0]['capteur_id']} "
                 f"({record[0]['zone']}) le {record[0]['timestamp']}"
        )
    # 3. Humidité moyenne des capteurs (état actuel).
    c6.metric(
        "Humidite moyenne (actuelle)",
        f"{df['humidite'].mean():.2f} %"
    )

    # --- 5. Capteurs critiques ---------------------------------------
    critiques = df[df["temperature"] > SEUIL_CRITIQUE]
    st.subheader(f"Capteurs critiques (> {SEUIL_CRITIQUE} °C)")
    if critiques.empty:
        st.success("Aucun capteur critique.")
    else:
        st.dataframe(critiques, width="stretch", hide_index=True)

    st.subheader("Etat actuel des capteurs")
    st.dataframe(df, width="stretch", hide_index=True)

    # --- 4. Température moyenne par zone -----------------------------
    # Calculée par MongoDB sur tout l'historique (agrégation $group),
    # plus représentative que la moyenne des 10 dernières valeurs.
    par_zone = list(db["mesures"].aggregate([
        {"$match": {"zone": {"$ne": None}, "temperature": {"$ne": None}}},
        {"$group": {
            "_id": "$zone",
            "temperature_moyenne": {"$avg": "$temperature"},
            "humidite_moyenne": {"$avg": "$humidite"},
            "mesures": {"$sum": 1}
        }},
        {"$sort": {"_id": 1}}
    ]))

    if par_zone:
        df_zone = (
            pd.DataFrame(par_zone)
            .rename(columns={"_id": "zone"})
            .set_index("zone")
        )
        st.subheader("Temperature moyenne par zone (historique)")
        g1, g2 = st.columns([2, 1])
        g1.bar_chart(df_zone["temperature_moyenne"], y_label="°C")
        g2.dataframe(df_zone.round(2), width="stretch")

    # --- 6. Graphique des dernières mesures --------------------------
    if historique:
        df_hist = pd.DataFrame(historique)
        df_hist["timestamp"] = pd.to_datetime(
            df_hist["timestamp"], format="ISO8601"
        )
        df_hist = df_hist.sort_values("timestamp")

        st.subheader("Dernieres mesures (100)")
        st.line_chart(
            df_hist,
            x="timestamp",
            y="temperature",
            color="zone",
            y_label="°C"
        )

        st.dataframe(
            df_hist.sort_values("timestamp", ascending=False),
            width="stretch",
            hide_index=True
        )


dashboard()
