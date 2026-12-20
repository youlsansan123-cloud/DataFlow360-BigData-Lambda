"""
DataFlow 360 — Supervision temps réel et analytique des ventes (Architecture Lambda)

Lancer :  streamlit run observability-bi/app.py --server.port 8501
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

try:
    from sqlalchemy import create_engine
except ImportError:
    create_engine = None

st.set_page_config(
    page_title="DataFlow 360",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="auto",
)

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_PARQUET_PATH = os.path.join(REPO_ROOT, "data", "ventes.parquet")
PARQUET_PATH = os.environ.get("PARQUET_PATH", DEFAULT_PARQUET_PATH)
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.environ.get("KAFKA_TOPIC", "ventes")
STREAMLIT_WRITE_LOCAL_PARQUET = (
    os.environ.get("STREAMLIT_WRITE_LOCAL_PARQUET", "true").lower()
    not in {"0", "false", "no"}
)
SERVICES_HOST = os.environ.get("SERVICES_HOST", "localhost")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", SERVICES_HOST)
POSTGRES_PORT = int(os.environ.get("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.environ.get("POSTGRES_DB", "datadb")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "user")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "password")
ADMINER_PORT = int(os.environ.get("ADMINER_PORT", "8082"))
BATCH_KPI_DIR = os.environ.get("BATCH_KPI_DIR", os.path.join(REPO_ROOT, "data", "batch_kpi"))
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
  --df-navy: #071329;
  --df-cyan: #22d3ee;
  --df-blue: #2563eb;
  --df-line: rgba(127, 127, 127, .24);
  --df-card: rgba(127, 127, 127, .06);
}

.stApp, .stApp h1, .stApp h2, .stApp h3, .stApp h4, .stApp p, .stApp label,
.stApp button, .stApp input, [data-testid="stMarkdownContainer"] {
  font-family: 'Manrope', system-ui, -apple-system, 'Segoe UI', sans-serif;
}

.block-container, [data-testid="stMainBlockContainer"] {
  max-width: 1320px;
  padding: 1.25rem 2rem 3rem;
}
footer { visibility: hidden; }

@keyframes pulse-live {
  0%, 100% { box-shadow: 0 0 0 0 rgba(34, 197, 94, .55); }
  50% { box-shadow: 0 0 0 6px rgba(34, 197, 94, 0); }
}
@keyframes pulse-sim {
  0%, 100% { box-shadow: 0 0 0 0 rgba(245, 158, 11, .55); }
  50% { box-shadow: 0 0 0 6px rgba(245, 158, 11, 0); }
}

.hero {
  position: relative; overflow: hidden;
  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
  gap: 1.2rem 2rem;
  background: radial-gradient(circle at 88% 18%, rgba(34,211,238,.22), transparent 44%),
              linear-gradient(135deg, #061024 0%, #0e254e 55%, #0a3656 100%);
  color: #fff;
  border-radius: 16px;
  border: 1px solid rgba(56, 189, 248, .22);
  border-bottom: 3px solid var(--df-cyan);
  box-shadow: 0 14px 34px rgba(6, 16, 36, .22);
  padding: clamp(1.15rem, 3vw, 1.85rem) clamp(1.15rem, 3vw, 2.1rem);
  margin-bottom: 1.25rem;
}
.hero-badge {
  display: inline-flex; align-items: center; gap: .45rem;
  padding: .24rem .68rem; border-radius: 999px; margin-bottom: .55rem;
  background: rgba(34, 211, 238, .14); border: 1px solid rgba(34, 211, 238, .35);
  color: #7dd3fc; font-size: .72rem; font-weight: 800; letter-spacing: .08em; text-transform: uppercase;
}
.hero-title {
  font-size: clamp(1.5rem, 3.4vw, 2.25rem); font-weight: 800; line-height: 1.12; color: #fff;
  letter-spacing: -.02em;
}
.hero-sub {
  margin-top: .42rem; color: #cbd5e1; font-size: clamp(.86rem, 1.5vw, .98rem); max-width: 52ch;
}
.pipe { display: flex; flex-wrap: wrap; gap: .5rem; }
.node {
  display: inline-flex; align-items: center; gap: .5rem;
  padding: .48rem .85rem; border-radius: 10px;
  background: rgba(255,255,255,.07); border: 1px solid rgba(255,255,255,.15);
  backdrop-filter: blur(6px);
  color: #f1f5f9; font-size: .83rem; font-weight: 700; white-space: nowrap;
  transition: transform .15s ease, background .15s ease;
}
.node:hover { transform: translateY(-1px); background: rgba(255,255,255,.12); }
.node small { font-weight: 500; opacity: .72; }
.node .dot { width: .55rem; height: .55rem; border-radius: 50%; background: #64748b; }
.node.up .dot   { background: #22c55e; animation: pulse-live 2.2s infinite; }
.node.down .dot { background: #ef4444; box-shadow: 0 0 0 3px rgba(239,68,68,.25); }
.node.sim .dot  { background: #f59e0b; animation: pulse-sim 2.2s infinite; }

.kpi-grid {
  display: grid; gap: .95rem; margin: .85rem 0 1.35rem;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
}
.kpi {
  position: relative;
  border: 1px solid var(--df-line); border-top: 3px solid var(--accent, #2563eb);
  background: var(--df-card); border-radius: 12px; padding: 1.05rem 1.15rem; min-width: 0;
  transition: transform .18s ease, box-shadow .18s ease, border-color .18s ease;
}
.kpi:hover {
  transform: translateY(-2px);
  box-shadow: 0 10px 24px rgba(15, 23, 42, .08);
  border-color: var(--accent, #2563eb);
}
.kpi-top { display: flex; align-items: center; justify-content: space-between; gap: .5rem; }
.kpi-label { font-size: .84rem; font-weight: 700; opacity: .74; text-transform: uppercase; letter-spacing: .03em; }
.kpi-icon {
  display: inline-flex; align-items: center; justify-content: center;
  width: 2rem; height: 2rem; border-radius: 8px; font-size: 1rem;
  background: rgba(127, 127, 127, .12);
}
.kpi-value {
  margin-top: .35rem; font-size: clamp(1.45rem, 2.5vw, 2rem); font-weight: 800; line-height: 1.12;
  font-variant-numeric: tabular-nums; overflow-wrap: anywhere;
}
.kpi-unit { margin-left: .3rem; font-size: .82rem; font-weight: 700; opacity: .65; }
.kpi-note { margin-top: .48rem; font-size: .8rem; opacity: .7; font-weight: 500; }

.lambda-grid {
  display: grid; gap: .85rem; margin: .5rem 0 1.15rem;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
}
.lambda-card {
  border: 1px solid var(--df-line); background: var(--df-card);
  border-radius: 12px; padding: .9rem 1rem;
}
.lambda-title { font-size: .88rem; font-weight: 800; margin-bottom: .25rem; }
.lambda-desc { font-size: .8rem; opacity: .75; line-height: 1.4; }
.lambda-pill {
  display: inline-block; margin-top: .45rem; padding: .16rem .55rem; border-radius: 999px;
  font-size: .72rem; font-weight: 700; background: rgba(37, 99, 235, .14); color: #3b82f6;
}

.sidebar-brand {
  padding: .75rem .9rem; border-radius: 12px; margin-bottom: .85rem;
  background: linear-gradient(135deg, #071329, #0f2a57); color: #fff;
  border-left: 3px solid var(--df-cyan);
}
.sidebar-brand b { font-size: 1rem; letter-spacing: -.01em; }
.sidebar-brand div { font-size: .76rem; color: #bae6fd; margin-top: .15rem; }

[data-baseweb="tab-list"] { overflow-x: auto; gap: .35rem; border-bottom: 1px solid var(--df-line); }
[data-baseweb="tab"] { font-weight: 700; white-space: nowrap; padding: .55rem .95rem; }
[data-testid="stSidebar"] .stButton > button { font-weight: 700; border-radius: 9px; }
.svc {
  display: flex; align-items: center; justify-content: space-between; gap: .5rem;
  border: 1px solid var(--df-line); background: var(--df-card);
  border-radius: 9px; padding: .52rem .75rem; margin-bottom: .4rem; font-size: .86rem; font-weight: 600;
}
.svc .state { display: inline-flex; align-items: center; gap: .4rem; font-weight: 600; opacity: .85; font-size: .8rem; }
.svc .dot { width: .5rem; height: .5rem; border-radius: 50%; background: #94a3b8; }
.svc.up .dot { background: #22c55e; animation: pulse-live 2.2s infinite; }
.svc.down .dot { background: #ef4444; }
.svc.sim .dot { background: #f59e0b; animation: pulse-sim 2.2s infinite; }

@media (max-width: 900px) {
  .block-container, [data-testid="stMainBlockContainer"] { padding: 1rem 1.1rem 2.5rem; }
}
@media (max-width: 600px) {
  .block-container, [data-testid="stMainBlockContainer"] { padding: .75rem .7rem 2rem; }
  .hero { border-radius: 12px; }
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
        "postgres": check_port(POSTGRES_HOST, POSTGRES_PORT),
    }


def load_batch_kpi_produits(df_fallback: pd.DataFrame) -> tuple[pd.DataFrame, str]:
    """Lit les KPI Batch depuis PostgreSQL (Serving Layer), Spark Parquet, ou calcule un fallback local."""
    status = services_status()

    if status["postgres"] and create_engine is not None:
        try:
            url = (
                f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
                f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
            )
            engine = create_engine(url, connect_args={"connect_timeout": 2})
            try:
                df_pg = pd.read_sql("SELECT * FROM kpi_produits ORDER BY ca_total DESC", engine)
            finally:
                engine.dispose()
            if not df_pg.empty:
                return df_pg, "PostgreSQL (Serving Layer)"
        except Exception:
            pass

    spark_kpi_path = os.path.join(BATCH_KPI_DIR, "kpi_produits")
    if os.path.exists(spark_kpi_path):
        try:
            df_spark = pd.read_parquet(spark_kpi_path)
            if not df_spark.empty:
                return df_spark.sort_values("ca_total", ascending=False), "Spark Batch (Parquet)"
        except Exception:
            pass

    df_local = (
        df_fallback.groupby("produit", as_index=False)
        .agg(
            nb_transactions=("vente_id", "count"),
            quantite_totale=("quantite", "sum"),
            ca_total=("chiffre_affaires", "sum"),
            panier_moyen=("chiffre_affaires", "mean"),
            prix_min=("prix", "min"),
            prix_max=("prix", "max"),
            derniere_vente=("date_heure", "max"),
        )
        .sort_values("ca_total", ascending=False)
    )
    df_local["panier_moyen"] = df_local["panier_moyen"].round(2)
    return df_local, "Calcul local (Mode Sandbox — sans Docker)"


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
                if STREAMLIT_WRITE_LOCAL_PARQUET:
                    write_to_parquet(ventes)

            services_status.clear()
            dest = "Kafka & Parquet" if STREAMLIT_WRITE_LOCAL_PARQUET else "Kafka"
            st.toast(f"{nb_events} transactions publiées sur {dest}", icon="✅")
            return
        except Exception:
            pass

    # Mode 2 : Fallback Sandbox Cloud (Streamlit Community Cloud sans cluster Docker)
    write_to_parquet(ventes)
    services_status.clear()
    st.toast(f"{nb_events} transactions simulées (Mode Sandbox Cloud)", icon="☁️")


ensure_cloud_seed_data()

with st.sidebar:
    st.markdown(
        '<div class="sidebar-brand"><b>⚡ DataFlow 360</b>'
        "<div>Architecture Lambda · Big Data</div></div>",
        unsafe_allow_html=True,
    )
    st.subheader("Simulateur temps réel")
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
        ("PostgreSQL", str(POSTGRES_PORT), status["postgres"], f"http://{SERVICES_HOST}:{ADMINER_PORT}"),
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

    mode_badge = "ARCHITECTURE LAMBDA · SANDBOX CLOUD" if is_sandbox else "ARCHITECTURE LAMBDA · CLUSTER LIVE"
    st.markdown(
        compact(
            f"""
            <div class="hero notranslate" translate="no">
              <div>
                <div class="hero-badge">● {mode_badge}</div>
                <div class="hero-title">⚡ DataFlow 360</div>
                <div class="hero-sub">Supervision temps réel et analytique des ventes —
                  Kafka, Parquet, Apache Spark &amp; PostgreSQL.</div>
              </div>
              <div class="pipe">
                {node("Kafka", "9092", status["kafka"], sandbox_fallback=True)}
                {node("Spark", "8080", status["spark"])}
                {node("HDFS", "9870", status["hdfs"])}
                {node("PostgreSQL", str(POSTGRES_PORT), status["postgres"])}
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
        col_f1, col_f2, col_f3 = st.columns([3.4, 1.1, 0.9], vertical_alignment="bottom")
    except TypeError:
        col_f1, col_f2, col_f3 = st.columns([3.4, 1.1, 0.9])
    with col_f1:
        selected = st.multiselect("Filtrer par produit", options=produits, default=produits)
    with col_f2:
        if st.button("⚡ Simuler +25 ventes", type="primary", **STRETCH):
            publish_sales(25)
            st.rerun()
    with col_f3:
        if st.button("🔄 Actualiser", **STRETCH):
            services_status.clear()
            st.rerun()

    if not selected:
        st.warning("Sélectionnez au moins un produit pour afficher les statistiques.")
        return
    df = df_raw[df_raw["produit"].isin(selected)]

    ca_total = df["chiffre_affaires"].sum()
    ca_by_prod = df.groupby("produit")["chiffre_affaires"].sum()
    best = ca_by_prod.idxmax()
    best_share = (ca_by_prod.max() / ca_total * 100) if ca_total > 0 else 0.0
    avg_items = df["quantite"].mean()
    last_ts = df["date_heure"].max().strftime("%d/%m/%Y %H:%M:%S")
    cards = [
        ("Transactions", "🧾", fr(len(df)), "", f"Dernière : {last_ts}", "#2563eb"),
        ("Chiffre d'affaires", "💰", fr(ca_total), "FCFA", f"Top : {html.escape(str(best))} ({best_share:.0f}%)", "#06b6d4"),
        ("Panier moyen", "🛒", fr(df["chiffre_affaires"].mean()), "FCFA", f"Record : {fr(df['chiffre_affaires'].max())} FCFA", "#8b5cf6"),
        ("Articles vendus", "📦", fr(df["quantite"].sum()), "", f"Moyenne : {avg_items:.1f} art. / vente", "#10b981"),
    ]
    st.markdown(
        '<div class="kpi-grid notranslate" translate="no">'
        + "".join(
            compact(
                f"""<div class="kpi" style="--accent:{color}">
                <div class="kpi-top"><span class="kpi-label">{label}</span><span class="kpi-icon">{icon}</span></div>
                <div class="kpi-value">{value}<span class="kpi-unit">{unit}</span></div>
                <div class="kpi-note">{note}</div></div>"""
            )
            for label, icon, value, unit, note, color in cards
        )
        + "</div>",
        unsafe_allow_html=True,
    )

    tab1, tab2, tab3, tab4 = st.tabs(
        ["📊 Vue analytique", "📈 Flux temporel", "🧾 Données Parquet", "🏛️ Couche Batch (Spark / SQL)"]
    )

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
            fig.update_traces(
                textposition="outside",
                cliponaxis=False,
                hovertemplate="<b>%{y}</b><br>CA : %{x:,.0f} FCFA<extra></extra>",
            )
            try:
                fig.update_traces(marker_cornerradius=8)
            except Exception:
                pass
            show_fig(style_fig(fig))
        with c2:
            st.subheader("Part des quantités vendues")
            vol = df.groupby("produit", as_index=False)["quantite"].sum()
            total_qty = int(vol["quantite"].sum())
            fig = px.pie(vol, names="produit", values="quantite", hole=0.62,
                         color="produit", color_discrete_map=color_map)
            fig.update_traces(
                textinfo="percent",
                sort=False,
                hovertemplate="<b>%{label}</b><br>%{value:,} articles (%{percent})<extra></extra>",
            )
            fig.add_annotation(
                text=f"<b>{fr(total_qty)}</b><br><span style='font-size:12px;opacity:0.7'>articles</span>",
                x=0.5, y=0.5, font_size=18, showarrow=False,
            )
            fig.update_layout(legend=dict(orientation="h", yanchor="top", y=-0.05, x=0.5, xanchor="center"))
            show_fig(style_fig(fig))

        st.subheader("Top 5 des plus grosses transactions")
        top = df.nlargest(5, "chiffre_affaires")[["vente_id", "date_heure", "produit", "quantite", "chiffre_affaires"]]
        max_ca = float(top["chiffre_affaires"].max()) if not top.empty else 1.0
        st.dataframe(
            top, hide_index=True, **STRETCH,
            column_config={
                "vente_id": "Vente #",
                "date_heure": st.column_config.DatetimeColumn("Date et heure", format="DD/MM/YYYY HH:mm:ss"),
                "produit": "Produit",
                "quantite": st.column_config.NumberColumn("Quantité", format="%d"),
                "chiffre_affaires": st.column_config.ProgressColumn(
                    "Montant (FCFA)", format="%,.0f FCFA", min_value=0, max_value=max_ca
                ),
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
            fig.update_traces(
                line=dict(width=2.6, shape="spline"),
                fillcolor="rgba(37, 99, 235, 0.14)",
                hovertemplate="<b>%{x|%d/%m %H:%M}</b><br>Cumul : %{y:,.0f} FCFA<extra></extra>",
            )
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

    with tab4:
        st.subheader("Architecture Lambda — Couche Batch & Serving Layer")
        batch_df, batch_source = load_batch_kpi_produits(df)
        speed_state = "Kafka Actif" if status["kafka"] else "Sandbox Parquet"
        batch_state = "Spark Actif" if status["spark"] else "Prêt (Spark Batch)"
        serve_state = "PostgreSQL Actif" if status["postgres"] else "Fallback Local"
        st.markdown(
            compact(
                f"""
                <div class="lambda-grid notranslate" translate="no">
                  <div class="lambda-card">
                    <div class="lambda-title">⚡ 1. Speed Layer</div>
                    <div class="lambda-desc">Ingestion temps réel des ventes JSON (Kafka) et ajout atomique en Parquet (Snappy).</div>
                    <span class="lambda-pill">{speed_state}</span>
                  </div>
                  <div class="lambda-card">
                    <div class="lambda-title">⚙️ 2. Batch Layer</div>
                    <div class="lambda-desc">Traitement distribué Apache Spark : nettoyage et agrégations consolidées sur l'historique.</div>
                    <span class="lambda-pill">{batch_state}</span>
                  </div>
                  <div class="lambda-card">
                    <div class="lambda-title">🏛️ 3. Serving Layer</div>
                    <div class="lambda-desc">Tables SQL pré-calculées (kpi_produits, kpi_horaires) pour une consultation BI instantanée.</div>
                    <span class="lambda-pill">{serve_state}</span>
                  </div>
                </div>
                """
            ),
            unsafe_allow_html=True,
        )
        batch_df_filtered = batch_df[batch_df["produit"].isin(selected)] if "produit" in batch_df.columns else batch_df
        st.caption(f"Source active des KPI ci-dessous : **{batch_source}**")
        st.dataframe(
            batch_df_filtered,
            hide_index=True,
            **STRETCH,
            column_config={
                "produit": "Produit",
                "nb_transactions": st.column_config.NumberColumn("Transactions", format="%d"),
                "quantite_totale": st.column_config.NumberColumn("Articles vendus", format="%d"),
                "ca_total": st.column_config.NumberColumn("CA Total (FCFA)", format="%.0f"),
                "panier_moyen": st.column_config.NumberColumn("Panier moyen (FCFA)", format="%.0f"),
                "prix_min": st.column_config.NumberColumn("Prix min (FCFA)", format="%.0f"),
                "prix_max": st.column_config.NumberColumn("Prix max (FCFA)", format="%.0f"),
                "derniere_vente": st.column_config.DatetimeColumn("Dernière vente", format="DD/MM/YYYY HH:mm:ss"),
                "calcule_le": st.column_config.DatetimeColumn("Calculé le", format="DD/MM/YYYY HH:mm:ss"),
            },
        )
        with st.expander("Exécuter le job PySpark Batch (avec Docker)"):
            st.code(
                "docker exec spark-master /spark/bin/spark-submit \\\n"
                "  --packages org.postgresql:postgresql:42.7.3 \\\n"
                "  /opt/spark-apps/jobs/ventes_batch_analytics.py --write-postgres",
                language="bash",
            )


dashboard()