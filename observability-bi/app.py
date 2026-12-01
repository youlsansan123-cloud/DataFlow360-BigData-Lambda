"""
DataFlow 360 — Supervision des ventes (batch + temps réel)

Lancer :  streamlit run app.py --server.port 8501
"""
import html
import json
import os
import random
import socket
import time

import pandas as pd
import plotly.express as px
import streamlit as st

try:
    from kafka import KafkaProducer
except ImportError:
    KafkaProducer = None

st.set_page_config(
    page_title="DataFlow 360",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="auto",
)

PARQUET_PATH = os.environ.get(
    "PARQUET_PATH", os.path.expanduser("~/tp4-kafka-streaming/data/ventes.parquet")
)
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = "ventes"
SERVICES_HOST = os.environ.get("SERVICES_HOST", "localhost")
APP_TZ = os.environ.get("APP_TZ", "Africa/Abidjan")
PRODUITS = ["Téléphone", "Ordinateur", "Casque", "Tablette"]
PRIX_CATALOGUE = {
    "Téléphone": (85000, 450000),
    "Ordinateur": (250000, 850000),
    "Casque": (15000, 95000),
    "Tablette": (110000, 380000),
}
PALETTE = ["#2563eb", "#06b6d4", "#8b5cf6", "#10b981", "#f59e0b", "#ec4899"]
REQUIRED_COLS = {"vente_id", "produit", "prix", "quantite", "timestamp"}

try:
    _NEW_API = tuple(int(x) for x in st.__version__.split(".")[:2]) >= (1, 50)
except ValueError:
    _NEW_API = False
STRETCH = {"width": "stretch"} if _NEW_API else {"use_container_width": True}

if hasattr(st, "fragment"):
    fragment = st.fragment
else:
    def fragment(run_every=None):
        def deco(fn):
            return fn
        return deco

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Manrope:wght@400;500;600;700;800&display=swap');

:root {
  --df-navy: #0b1b3a;
  --df-cyan: #22d3ee;
  --df-line: rgba(127, 127, 127, .28);
  --df-card: rgba(127, 127, 127, .07);
}

.stApp, .stApp h1, .stApp h2, .stApp h3, .stApp h4, .stApp p, .stApp label,
.stApp button, .stApp input, [data-testid="stMarkdownContainer"] {
  font-family: 'Manrope', system-ui, -apple-system, 'Segoe UI', sans-serif;
}

.block-container, [data-testid="stMainBlockContainer"] {
  max-width: 1280px;
  padding: 1.25rem 2rem 3rem;
}
footer { visibility: hidden; }

.hero {
  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
  gap: 1rem 2rem;
  background: var(--df-navy); color: #fff;
  border-radius: 14px; border-bottom: 3px solid var(--df-cyan);
  padding: clamp(1rem, 3vw, 1.7rem) clamp(1rem, 3vw, 2rem);
  margin-bottom: 1.25rem;
}
.hero-title { font-size: clamp(1.4rem, 3.4vw, 2.1rem); font-weight: 800; line-height: 1.15; color: #fff; }
.hero-sub { margin-top: .4rem; color: #b6c4e0; font-size: clamp(.85rem, 1.6vw, .98rem); max-width: 46ch; }
.pipe { display: flex; flex-wrap: wrap; gap: .5rem; }
.node {
  display: inline-flex; align-items: center; gap: .5rem;
  padding: .45rem .8rem; border-radius: 8px;
  background: rgba(255,255,255,.08); border: 1px solid rgba(255,255,255,.16);
  color: #e6edf9; font-size: .84rem; font-weight: 700; white-space: nowrap;
}
.node small { font-weight: 500; opacity: .7; }
.node .dot { width: .55rem; height: .55rem; border-radius: 50%; background: #64748b; }
.node.up .dot   { background: #22c55e; box-shadow: 0 0 0 3px rgba(34,197,94,.25); }
.node.down .dot { background: #ef4444; box-shadow: 0 0 0 3px rgba(239,68,68,.25); }
.node.sim .dot  { background: #f59e0b; box-shadow: 0 0 0 3px rgba(245,158,11,.25); }

.kpi-grid {
  display: grid; gap: .9rem; margin: .75rem 0 1.25rem;
  grid-template-columns: repeat(auto-fit, minmax(215px, 1fr));
}
.kpi {
  border: 1px solid var(--df-line); border-left: 4px solid var(--accent, #2563eb);
  background: var(--df-card); border-radius: 10px; padding: 1rem 1.1rem; min-width: 0;
}
.kpi-label { font-size: .86rem; font-weight: 600; opacity: .72; }
.kpi-value {
  margin-top: .25rem; font-size: clamp(1.4rem, 2.5vw, 1.95rem); font-weight: 800; line-height: 1.15;
  font-variant-numeric: tabular-nums; overflow-wrap: anywhere;
}
.kpi-unit { margin-left: .3rem; font-size: .82rem; font-weight: 600; opacity: .65; }
.kpi-note { margin-top: .4rem; font-size: .8rem; opacity: .62; }

[data-baseweb="tab-list"] { overflow-x: auto; gap: .25rem; }
[data-baseweb="tab"] { font-weight: 700; white-space: nowrap; }
[data-testid="stSidebar"] .stButton > button { font-weight: 700; }
.svc {
  display: flex; align-items: center; justify-content: space-between; gap: .5rem;
  border: 1px solid var(--df-line); background: var(--df-card);
  border-radius: 8px; padding: .5rem .75rem; margin-bottom: .4rem; font-size: .88rem; font-weight: 600;
}
.svc .state { display: inline-flex; align-items: center; gap: .4rem; font-weight: 500; opacity: .8; }
.svc .dot { width: .5rem; height: .5rem; border-radius: 50%; background: #94a3b8; }
.svc.up .dot { background: #22c55e; }
.svc.down .dot { background: #ef4444; }
.svc.sim .dot { background: #f59e0b; }

@media (max-width: 900px) {
  .block-container, [data-testid="stMainBlockContainer"] { padding: 1rem 1.1rem 2.5rem; }
}
@media (max-width: 600px) {
  .block-container, [data-testid="stMainBlockContainer"] { padding: .75rem .7rem 2rem; }
  .hero { border-radius: 10px; }
  .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: .6rem; }
  .kpi { padding: .8rem .85rem; }
  .kpi-note { display: none; }
}
</style>
"""
st.markdown(CSS, unsafe_allow_html=True)

NO_TRANSLATE_JS = """<script>
const d = window.parent.document;
d.documentElement.setAttribute('translate', 'no');
d.documentElement.setAttribute('lang', 'fr');
d.body.classList.add('notranslate');
</script>"""
try:
    if hasattr(st, "iframe"):
        st.iframe(NO_TRANSLATE_JS, height=1)
    else:
        import streamlit.components.v1 as components
        components.html(NO_TRANSLATE_JS, height=0)
except Exception:
    pass


def compact(s: str) -> str:
    return "".join(line.strip() for line in s.splitlines())


def fr(n: float, decimals: int = 0) -> str:
    return f"{n:,.{decimals}f}".replace(",", "\u00a0")


def check_port(host: str, port: int, timeout: float = 0.25) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


@st.cache_data(ttl=3, show_spinner=False)
def services_status() -> dict:
    kafka_host, _, kafka_port = KAFKA_BROKER.partition(":")
    return {
        "kafka": check_port(kafka_host or "localhost", int(kafka_port or 9092)),
        "spark": check_port(SERVICES_HOST, 8080),
        "hdfs": check_port(SERVICES_HOST, 9870),
    }


def generate_events(nb_events: int, spread_hours: float = 0.0) -> list[dict]:
    now = time.time()
    ventes = []
    for _ in range(nb_events):
        prod = random.choice(PRODUITS)
        p_min, p_max = PRIX_CATALOGUE[prod]
        prix = round(random.randint(p_min, p_max), -3)
        ts = now - random.uniform(0, spread_hours * 3600) if spread_hours > 0 else now
        ventes.append(
            {
                "vente_id": random.randint(1000, 9999),
                "produit": prod,
                "prix": prix,
                "quantite": random.randint(1, 5),
                "timestamp": ts,
            }
        )
    return ventes


def write_to_parquet(ventes: list[dict]) -> None:
    df_new = pd.DataFrame(ventes)
    os.makedirs(os.path.dirname(PARQUET_PATH), exist_ok=True)
    if os.path.exists(PARQUET_PATH):
        try:
            df_old = pd.read_parquet(PARQUET_PATH)
            df_new = pd.concat([df_old, df_new], ignore_index=True)
        except Exception:
            pass

    tmp_path = f"{PARQUET_PATH}.tmp"
    df_new.to_parquet(tmp_path, engine="pyarrow", compression="snappy", index=False)
    os.replace(tmp_path, PARQUET_PATH)


def ensure_cloud_seed_data() -> None:
    """Pré-remplit le Data Lake Parquet si aucun broker Kafka n'est détecté (mode démo Cloud)."""
    status = services_status()
    if not status["kafka"] and not os.path.exists(PARQUET_PATH):
        seed_ventes = generate_events(150, spread_hours=18.0)
        write_to_parquet(seed_ventes)


@st.cache_data(show_spinner=False)
def load_data(path: str, mtime: float) -> pd.DataFrame:
    df = pd.read_parquet(path)
    if df.empty or not REQUIRED_COLS.issubset(df.columns):
        return pd.DataFrame(columns=list(REQUIRED_COLS) + ["chiffre_affaires", "date_heure"])

    df = df.dropna(subset=list(REQUIRED_COLS)).copy()
    if df.empty:
        return pd.DataFrame(columns=list(REQUIRED_COLS) + ["chiffre_affaires", "date_heure"])

    df["chiffre_affaires"] = df["prix"] * df["quantite"]
    ts = pd.to_datetime(df["timestamp"], unit="s", utc=True).dt.tz_convert(APP_TZ)
    df["date_heure"] = ts.dt.tz_localize(None)
    return df


def style_fig(fig, height: int = 360):
    fig.update_layout(
        height=height,
        margin=dict(t=10, b=10, l=10, r=10),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Manrope, system-ui, sans-serif"),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title_text=""),
    )
    fig.update_xaxes(showgrid=False, title_text=None)
    fig.update_yaxes(gridcolor="rgba(127,127,127,.2)")
    return fig


def show_fig(fig):
    st.plotly_chart(fig, config={"displayModeBar": False}, **STRETCH)


def publish_sales(nb_events: int) -> None:
    status = services_status()
    ventes = generate_events(nb_events, spread_hours=0.0)

    # Mode 1 : Broker Kafka actif (Local Docker / GitHub Codespaces)
    if status["kafka"] and KafkaProducer is not None:
        try:
            with st.spinner("Publication vers Kafka en cours…"):
                producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BROKER,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    request_timeout_ms=3000,
                )
                try:
                    for vente in ventes:
                        producer.send(TOPIC_NAME, vente)
                    producer.flush()
                finally:
                    producer.close()
                write_to_parquet(ventes)

            services_status.clear()
            st.toast(f"{nb_events} transactions publiées sur Kafka & Parquet", icon="✅")
            return
        except Exception:
            pass

    # Mode 2 : Fallback Sandbox Cloud (Streamlit Community Cloud sans cluster Docker)
    write_to_parquet(ventes)
    services_status.clear()
    st.toast(f"{nb_events} transactions simulées (Mode Sandbox Cloud)", icon="☁️")


ensure_cloud_seed_data()

with st.sidebar:
    st.header("⚡ Simulateur temps réel")
    st.caption("Envoie des transactions JSON au broker Kafka et les ajoute au Data Lake.")
    nb_events = st.slider("Nombre de transactions", min_value=5, max_value=100, value=25, step=5)
    if st.button("🚀 Publier vers Kafka", type="primary", **STRETCH):
        publish_sales(nb_events)

    st.divider()
    st.subheader("Affichage")
    auto_refresh = st.toggle("Actualisation automatique", value=False)
    refresh_seconds = st.select_slider(
        "Intervalle (secondes)", options=[5, 10, 30, 60], value=10, disabled=not auto_refresh
    )

    st.divider()
    st.subheader("Services")
    status = services_status()
    is_sandbox = not status["kafka"]
    services = [
        ("Kafka broker", "9092", status["kafka"], None),
        ("Spark master", "8080", status["spark"], f"http://{SERVICES_HOST}:8080"),
        ("Hadoop HDFS", "9870", status["hdfs"], f"http://{SERVICES_HOST}:9870"),
    ]
    for name, port, up, url in services:
        if up:
            label, css = "Actif", "up"
        elif is_sandbox and name == "Kafka broker":
            label, css = "Sandbox Cloud", "sim"
        else:
            label, css = "En veille", ""
        st.markdown(
            compact(
                f"""<div class="svc {css}"><span>{name}</span>
                <span class="state"><span class="dot"></span>{label} · {port}</span></div>"""
            ),
            unsafe_allow_html=True,
        )
        if up and url:
            st.link_button(f"Ouvrir {name.split()[0]} UI", url, **STRETCH)


@fragment(run_every=refresh_seconds if auto_refresh else None)
def dashboard():
    status = services_status()
    is_sandbox = not status["kafka"]

    def node(label: str, port: str, up: bool, sandbox_fallback: bool = False) -> str:
        css = "up" if up else ("sim" if sandbox_fallback else "")
        return f'<span class="node {css}"><span class="dot"></span>{label} <small>{port}</small></span>'

    st.markdown(
        compact(
            f"""
            <div class="hero notranslate" translate="no">
              <div>
                <div class="hero-title">⚡ DataFlow 360</div>
                <div class="hero-sub">Supervision des ventes en batch et en temps réel,
                  sur une architecture Lambda conteneurisée.</div>
              </div>
              <div class="pipe">
                {node("Kafka", "9092", status["kafka"], sandbox_fallback=True)}
                {node("Spark", "8080", status["spark"])}
                {node("HDFS", "9870", status["hdfs"])}
                <span class="node"><span class="dot up" style="background:#22d3ee"></span>Parquet <small>Snappy</small></span>
              </div>
            </div>
            """
        ),
        unsafe_allow_html=True,
    )

    if is_sandbox:
        st.info(
            "☁️ **Mode Démonstration Cloud (Sandbox)** : Le cluster Docker local (Kafka / Spark / HDFS) n'étant pas hébergé sur ce serveur web, "
            "l'application fonctionne sur un Data Lake Parquet pré-alimenté. Cliquez sur **🚀 Publier vers Kafka** à gauche pour injecter de nouvelles ventes en direct."
        )

    if not os.path.exists(PARQUET_PATH):
        st.info("Aucune donnée pour l'instant. Cliquez sur **Publier vers Kafka** dans le menu de gauche.")
        return

    try:
        df_raw = load_data(PARQUET_PATH, os.path.getmtime(PARQUET_PATH))
    except Exception as e:
        st.error(f"Erreur lors de la lecture du fichier Parquet (`{PARQUET_PATH}`) : {e}")
        return

    if df_raw.empty:
        st.info("Le Data Lake Parquet est actuellement vide ou incomplet. Publiez des transactions pour démarrer.")
        return

    produits = sorted(df_raw["produit"].unique())
    color_map = {p: PALETTE[i % len(PALETTE)] for i, p in enumerate(produits)}

    try:
        col_f1, col_f2 = st.columns([4, 1], vertical_alignment="bottom")
    except TypeError:
        col_f1, col_f2 = st.columns([4, 1])
    with col_f1:
        selected = st.multiselect("Produits affichés", options=produits, default=produits)
    with col_f2:
        if st.button("🔄 Actualiser", **STRETCH):
            services_status.clear()
            st.rerun()

    if not selected:
        st.warning("Sélectionnez au moins un produit pour afficher les statistiques.")
        return
    df = df_raw[df_raw["produit"].isin(selected)]

    ca_total = df["chiffre_affaires"].sum()
    best = df.groupby("produit")["chiffre_affaires"].sum().idxmax()
    last_ts = df["date_heure"].max().strftime("%d/%m/%Y %H:%M:%S")
    cards = [
        ("Transactions ingérées", fr(len(df)), "", f"Dernière le {last_ts}", "#2563eb"),
        ("Chiffre d'affaires total", fr(ca_total), "FCFA", f"Meilleur produit : {html.escape(str(best))}", "#06b6d4"),
        ("Panier moyen", fr(df["chiffre_affaires"].mean()), "FCFA", f"Maximum : {fr(df['chiffre_affaires'].max())} FCFA", "#8b5cf6"),
        ("Articles vendus", fr(df["quantite"].sum()), "", f"{len(selected)} produit(s) sélectionné(s)", "#10b981"),
    ]
    st.markdown(
        '<div class="kpi-grid notranslate" translate="no">'
        + "".join(
            compact(
                f"""<div class="kpi" style="--accent:{color}">
                <div class="kpi-label">{label}</div>
                <div class="kpi-value">{value}<span class="kpi-unit">{unit}</span></div>
                <div class="kpi-note">{note}</div></div>"""
            )
            for label, value, unit, note, color in cards
        )
        + "</div>",
        unsafe_allow_html=True,
    )

    tab1, tab2, tab3 = st.tabs(["📊 Vue analytique", "📈 Flux temporel", "🧾 Données Parquet"])

    with tab1:
        c1, c2 = st.columns(2)
        with c1:
            st.subheader("Chiffre d'affaires par produit")
            ca_prod = df.groupby("produit", as_index=False)["chiffre_affaires"].sum().sort_values("chiffre_affaires")
            fig = px.bar(
                ca_prod, x="chiffre_affaires", y="produit", orientation="h", color="produit",
                color_discrete_map=color_map, text_auto=".3s",
                labels={"produit": "", "chiffre_affaires": "Chiffre d'affaires (FCFA)"},
            )
            fig.update_layout(showlegend=False)
            fig.update_traces(textposition="outside", cliponaxis=False)
            show_fig(style_fig(fig))
        with c2:
            st.subheader("Part des quantités vendues")
            vol = df.groupby("produit", as_index=False)["quantite"].sum()
            fig = px.pie(vol, names="produit", values="quantite", hole=0.55,
                         color="produit", color_discrete_map=color_map)
            fig.update_traces(textinfo="percent", sort=False)
            fig.update_layout(legend=dict(orientation="h", yanchor="top", y=-0.05, x=0.5, xanchor="center"))
            show_fig(style_fig(fig))

        st.subheader("Cinq plus grosses transactions")
        top = df.nlargest(5, "chiffre_affaires")[["vente_id", "date_heure", "produit", "quantite", "chiffre_affaires"]]
        st.dataframe(
            top, hide_index=True, **STRETCH,
            column_config={
                "vente_id": "Vente",
                "date_heure": st.column_config.DatetimeColumn("Date et heure", format="DD/MM/YYYY HH:mm:ss"),
                "produit": "Produit",
                "quantite": "Quantité",
                "chiffre_affaires": st.column_config.NumberColumn("Montant (FCFA)", format="%d"),
            },
        )

    with tab2:
        span = df["date_heure"].max() - df["date_heure"].min()
        freq, freq_label = (
            ("1min", "minute") if span < pd.Timedelta(hours=2)
            else ("1h", "heure") if span < pd.Timedelta(days=3)
            else ("1D", "jour")
        )
        c1, c2 = st.columns(2)
        with c1:
            st.subheader(f"Ventes par {freq_label}")
            flux = (
                df.groupby([pd.Grouper(key="date_heure", freq=freq), "produit"])["chiffre_affaires"]
                .sum().reset_index()
            )
            flux = flux[flux["chiffre_affaires"] > 0]
            fig = px.bar(
                flux, x="date_heure", y="chiffre_affaires", color="produit", color_discrete_map=color_map,
                labels={"date_heure": "", "chiffre_affaires": "Montant (FCFA)", "produit": "Produit"},
            )
            show_fig(style_fig(fig))
        with c2:
            st.subheader("Chiffre d'affaires cumulé")
            cumul = df.sort_values("date_heure").assign(cumul=lambda d: d["chiffre_affaires"].cumsum())
            fig = px.area(cumul, x="date_heure", y="cumul",
                          labels={"date_heure": "", "cumul": "Cumul (FCFA)"},
                          color_discrete_sequence=[PALETTE[0]])
            show_fig(style_fig(fig))

    with tab3:
        st.subheader("Aperçu du Data Lake")
        st.caption(f"`{PARQUET_PATH}` — {fr(len(df_raw))} lignes au total, {fr(len(df))} après filtre.")
        n_rows = st.select_slider("Lignes affichées", options=[25, 50, 100, 250, 500], value=50)
        view = df.sort_values("timestamp", ascending=False)[
            ["vente_id", "date_heure", "produit", "prix", "quantite", "chiffre_affaires"]
        ]
        st.dataframe(
            view.head(n_rows), hide_index=True, **STRETCH,
            column_config={
                "vente_id": "Vente",
                "date_heure": st.column_config.DatetimeColumn("Date et heure", format="DD/MM/YYYY HH:mm:ss"),
                "produit": "Produit",
                "prix": st.column_config.NumberColumn("Prix unitaire (FCFA)", format="%d"),
                "quantite": "Quantité",
                "chiffre_affaires": st.column_config.NumberColumn("Montant (FCFA)", format="%d"),
            },
        )
        st.download_button(
            "⬇️ Télécharger les données filtrées (CSV)",
            data=view.to_csv(index=False).encode("utf-8-sig"),
            file_name="ventes_filtrees.csv",
            mime="text/csv",
        )


dashboard()