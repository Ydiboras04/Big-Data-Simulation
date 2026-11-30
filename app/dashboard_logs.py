"""LogWatch - tableau de bord de supervision des logs web.

Lit uniquement MongoDB (base "logsweb"), alimentée par spark_logs.py.

Lancement (depuis la racine du dépôt) :
    streamlit run app/dashboard_logs.py
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from pymongo import MongoClient

FENETRE_RECENTE_MIN = 5      # indicateurs "récents" : 5 dernières minutes
HISTORIQUE_GRAPHIQUES_MIN = 30

st.set_page_config(page_title="Supervision logs web", layout="wide")
st.title("Supervision des logs du site web")
st.caption("Kafka → Spark Structured Streaming → MongoDB → Streamlit · "
           "rafraîchissement toutes les 2 secondes")


@st.cache_resource
def get_db():
    return MongoClient("mongodb://localhost:27017")["logsweb"]


db = get_db()


def iso_utc(minutes_avant):
    t = datetime.now(timezone.utc) - timedelta(minutes=minutes_avant)
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


@st.fragment(run_every="2s")
def dashboard():
    total_logs = db.logs.estimated_document_count()
    if total_logs == 0:
        st.info("Aucune donnee disponible. Lancer le producteur et spark_logs.py.")
        return

    # ------------------------------------------------------------------
    # Fenêtres récentes (calculées par Spark, 30 s par URL)
    # ------------------------------------------------------------------
    fen = pd.DataFrame(list(db.stats_fenetres.find(
        {"fenetre_debut": {"$gte": iso_utc(HISTORIQUE_GRAPHIQUES_MIN)}},
        {"_id": 0},
    )))
    recentes = (
        fen[fen["fenetre_debut"] >= iso_utc(FENETRE_RECENTE_MIN)]
        if not fen.empty else fen
    )

    # ------------------------------------------------------------------
    # Indicateurs
    # ------------------------------------------------------------------
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Requetes traitees", f"{total_logs:,}".replace(",", " "))

    if not recentes.empty:
        req = recentes["requetes"].sum()
        taux = recentes["erreurs_5xx"].sum() * 100 / req
        duree = (recentes["duree_moyenne_ms"] * recentes["requetes"]).sum() / req
        c2.metric(f"Requetes ({FENETRE_RECENTE_MIN} min)", int(req))
        c3.metric(f"Taux d'erreur 5xx ({FENETRE_RECENTE_MIN} min)", f"{taux:.1f} %")
        c4.metric(f"Temps de reponse moyen ({FENETRE_RECENTE_MIN} min)", f"{duree:.0f} ms")
    else:
        c2.metric(f"Requetes ({FENETRE_RECENTE_MIN} min)", "—")
        c3.metric(f"Taux d'erreur 5xx ({FENETRE_RECENTE_MIN} min)", "—")
        c4.metric(f"Temps de reponse moyen ({FENETRE_RECENTE_MIN} min)", "—")

    c5.metric(
        "Alertes / rejets",
        f"{db.alertes.estimated_document_count()} / "
        f"{db.rejets.estimated_document_count()}",
        help="Alertes : requetes 5xx ou > 2 s. Rejets : messages envoyes "
             "dans la Dead Letter Queue.",
    )

    # ------------------------------------------------------------------
    # Incident en cours : fenêtre récente avec un taux d'erreur élevé
    # ------------------------------------------------------------------
    incidents = list(db.stats_fenetres.find(
        {"alerte": True, "fenetre_debut": {"$gte": iso_utc(2)}},
        {"_id": 0},
    ).sort("fenetre_debut", -1))
    for inc in incidents:
        st.error(
            f"Incident sur {inc['url']} (fenetre {inc['fenetre_debut'][11:19]} UTC) : "
            f"{inc['taux_erreur']} % d'erreurs 5xx sur {inc['requetes']} requetes, "
            f"temps de reponse moyen {inc['duree_moyenne_ms']:.0f} ms"
        )
    if not incidents and not recentes.empty:
        st.success("Aucun incident dans les 2 dernieres minutes.")

    # ------------------------------------------------------------------
    # Graphiques temporels
    # ------------------------------------------------------------------
    if not fen.empty:
        fen["fenetre"] = pd.to_datetime(fen["fenetre_debut"])

        g1, g2 = st.columns(2)

        g1.subheader("Requetes par fenetre de 30 s")
        par_url = fen.pivot_table(
            index="fenetre", columns="url", values="requetes",
            aggfunc="sum", fill_value=0,
        )
        g1.area_chart(par_url, y_label="requetes")

        g2.subheader("Taux d'erreur 5xx par URL (%)")
        taux_url = fen.pivot_table(
            index="fenetre", columns="url", values="taux_erreur",
            aggfunc="max", fill_value=0,
        )
        g2.line_chart(taux_url, y_label="%")

    # ------------------------------------------------------------------
    # Agrégations MongoDB sur l'historique complet
    # ------------------------------------------------------------------
    g3, g4 = st.columns(2)

    par_page = pd.DataFrame(list(db.logs.aggregate([
        {"$group": {
            "_id": "$url",
            "requetes": {"$sum": 1},
            "duree_moyenne_ms": {"$avg": "$duree_ms"},
            "erreurs_5xx": {"$sum": {"$cond": [{"$gte": ["$code_http", 500]}, 1, 0]}},
        }},
        {"$sort": {"requetes": -1}},
    ])))
    if not par_page.empty:
        par_page = par_page.rename(columns={"_id": "url"}).set_index("url")
        g3.subheader("Temps de reponse moyen par page (ms)")
        g3.bar_chart(par_page["duree_moyenne_ms"].round(0), y_label="ms")

    par_classe = pd.DataFrame(list(db.logs.aggregate([
        {"$group": {"_id": "$code_http", "requetes": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ])))
    if not par_classe.empty:
        par_classe["code"] = par_classe["_id"].astype(str)
        g4.subheader("Repartition des codes HTTP")
        g4.bar_chart(par_classe.set_index("code")["requetes"], y_label="requetes")

    # ------------------------------------------------------------------
    # Tableaux
    # ------------------------------------------------------------------
    t1, t2 = st.columns(2)

    t1.subheader("Dernieres alertes")
    alertes = pd.DataFrame(list(db.alertes.find(
        {}, {"_id": 0, "timestamp": 1, "alerte": 1, "url": 1,
             "code_http": 1, "duree_ms": 1, "utilisateur": 1},
    ).sort("timestamp", -1).limit(15)))
    if alertes.empty:
        t1.success("Aucune alerte.")
    else:
        alertes["timestamp"] = alertes["timestamp"].str[11:19]
        t1.dataframe(alertes, width="stretch", hide_index=True)

    t2.subheader("Messages rejetes (Dead Letter Queue)")
    rejets = pd.DataFrame(list(db.rejets.find(
        {}, {"_id": 0, "motif": 1, "message_original": 1},
    ).sort("recu_le", -1).limit(15)))
    if rejets.empty:
        t2.success("Aucun message rejete.")
    else:
        t2.dataframe(rejets, width="stretch", hide_index=True)

    if not par_page.empty:
        st.subheader("Synthese par page")
        par_page["taux_erreur_%"] = (
            par_page["erreurs_5xx"] * 100 / par_page["requetes"]
        ).round(1)
        par_page["duree_moyenne_ms"] = par_page["duree_moyenne_ms"].round(0)
        st.dataframe(par_page, width="stretch")


dashboard()
