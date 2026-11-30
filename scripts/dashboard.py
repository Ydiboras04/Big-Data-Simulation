import streamlit as st
import pandas as pd
from pymongo import MongoClient

st.set_page_config(
    page_title="Big Data IoT",
    layout="wide"
)

st.title(
    "Dashboard de surveillance des capteurs"
)

client = MongoClient(
    "mongodb://localhost:27017"
)

db = client["bigdata"]


@st.fragment(run_every="2s")
def dashboard():

    latest = list(
        db["capteurs_latest"].find(
            {},
            {"_id": 0}
        )
    )

    historique = list(
        db["mesures"]
        .find(
            {},
            {"_id": 0}
        )
        .sort("_id", -1)
        .limit(100)
    )

    if not latest:
        st.info(
            "Aucune donnee disponible."
        )
        return

    df = pd.DataFrame(latest)

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Nombre de capteurs",
        len(df)
    )

    col2.metric(
        "Temperature moyenne",
        round(
            df["temperature"].mean(),
            2
        )
    )

    alertes = (
        df["temperature"] > 35
    ).sum()

    col3.metric(
        "Capteurs en alerte",
        int(alertes)
    )

    st.subheader(
        "Etat actuel des capteurs"
    )

    st.dataframe(
        df,
        use_container_width=True
    )

    if "zone" in df.columns:

        moyenne_zone = (
            df.groupby("zone")[
                "temperature"
            ]
            .mean()
        )

        st.subheader(
            "Temperature moyenne par zone"
        )

        st.bar_chart(
            moyenne_zone
        )

    if historique:

        df_hist = pd.DataFrame(
            historique
        )

        st.subheader(
            "100 dernieres mesures"
        )

        st.dataframe(
            df_hist,
            use_container_width=True
        )


dashboard()
