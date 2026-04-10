from __future__ import annotations

from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


APP_ROOT = Path(__file__).resolve().parents[2]
SILVER_PATH = APP_ROOT / "data_lake" / "silver" / "curated_flights"

NAVY = "#102033"
BLUE = "#2678d8"
SKY = "#80c2ff"
SAND = "#f3e2c7"
CLAY = "#db7a52"
INK = "#18324a"

st.set_page_config(page_title="Denver Flight Delay Dashboard", layout="wide")

st.markdown(
    f"""
    <style>
    .stApp {{
        background:
            radial-gradient(circle at 10% 10%, rgba(128,194,255,0.30), transparent 22%),
            radial-gradient(circle at 90% 10%, rgba(219,122,82,0.14), transparent 24%),
            linear-gradient(180deg, #eff5fb 0%, #f5efe4 42%, #eef6fb 100%);
        color: {INK};
    }}
    .block-container {{
        max-width: 1360px;
        padding-top: 1.2rem;
        padding-bottom: 2.6rem;
    }}
    h1, h2, h3 {{
        color: {INK};
        font-family: Georgia, "Times New Roman", serif;
    }}
    [data-testid="stSidebar"] {{
        background: linear-gradient(180deg, rgba(16,32,51,0.98) 0%, rgba(28,59,91,0.97) 100%);
        border-right: 1px solid rgba(255,255,255,0.08);
    }}
    [data-testid="stSidebar"] * {{
        color: white;
    }}
    .topbar {{
        background: linear-gradient(135deg, rgba(16,32,51,0.97) 0%, rgba(38,120,216,0.96) 100%);
        color: white;
        border-radius: 28px;
        padding: 1.4rem 1.6rem;
        box-shadow: 0 24px 60px rgba(16,32,51,0.18);
        border: 1px solid rgba(255,255,255,0.14);
        margin-bottom: 1rem;
    }}
    .topbar-grid {{
        display: grid;
        grid-template-columns: 1.5fr 0.9fr;
        gap: 1rem;
        align-items: center;
    }}
    .eyebrow {{
        text-transform: uppercase;
        letter-spacing: 0.18em;
        font-size: 0.76rem;
        font-weight: 700;
        color: {SAND};
    }}
    .headline {{
        font-size: 2.8rem;
        line-height: 1.02;
        font-weight: 700;
        margin: 0.5rem 0 0.7rem 0;
    }}
    .subline {{
        font-size: 1.02rem;
        color: rgba(255,255,255,0.92);
        max-width: 760px;
    }}
    .badge-wrap {{
        display: flex;
        flex-wrap: wrap;
        gap: 0.7rem;
        margin-top: 1rem;
    }}
    .badge {{
        border-radius: 999px;
        padding: 0.45rem 0.8rem;
        background: rgba(255,255,255,0.12);
        border: 1px solid rgba(255,255,255,0.18);
        font-size: 0.88rem;
    }}
    .hero-note {{
        background: rgba(255,255,255,0.13);
        border: 1px solid rgba(255,255,255,0.18);
        border-radius: 24px;
        padding: 1rem 1.05rem;
        backdrop-filter: blur(12px);
    }}
    .hero-note-title {{
        font-size: 0.86rem;
        text-transform: uppercase;
        letter-spacing: 0.14em;
        color: {SAND};
        margin-bottom: 0.45rem;
    }}
    .hero-note-text {{
        font-size: 1rem;
        line-height: 1.55;
    }}
    .section-label {{
        font-size: 0.82rem;
        text-transform: uppercase;
        letter-spacing: 0.18em;
        color: {BLUE};
        font-weight: 700;
        margin: 1rem 0 0.2rem 0;
    }}
    .metric-card {{
        background: rgba(255,255,255,0.66);
        border: 1px solid rgba(16,32,51,0.08);
        border-radius: 24px;
        padding: 1.15rem 1.15rem;
        min-height: 145px;
        box-shadow: 0 14px 34px rgba(16,32,51,0.07);
        backdrop-filter: blur(10px);
    }}
    .metric-label {{
        color: rgba(24,50,74,0.70);
        font-size: 0.92rem;
        margin-bottom: 0.6rem;
    }}
    .metric-value {{
        color: {NAVY};
        font-size: 2.15rem;
        font-weight: 800;
        margin-bottom: 0.35rem;
    }}
    .metric-note {{
        color: rgba(24,50,74,0.72);
        font-size: 0.9rem;
        line-height: 1.5;
    }}
    .panel {{
        background: rgba(255,255,255,0.68);
        border: 1px solid rgba(16,32,51,0.07);
        border-radius: 28px;
        padding: 1rem 1rem 0.7rem 1rem;
        box-shadow: 0 16px 38px rgba(16,32,51,0.07);
    }}
    .panel-title {{
        font-size: 1.18rem;
        font-weight: 700;
        color: {NAVY};
        margin-left: 0.25rem;
    }}
    .panel-sub {{
        color: rgba(24,50,74,0.67);
        font-size: 0.93rem;
        margin: 0.12rem 0 0.85rem 0.25rem;
    }}
    .filter-box {{
        background: rgba(255,255,255,0.08);
        border: 1px solid rgba(255,255,255,0.12);
        border-radius: 20px;
        padding: 0.85rem 0.9rem;
        margin-bottom: 0.8rem;
    }}
    .small-note {{
        color: rgba(255,255,255,0.80);
        font-size: 0.9rem;
        line-height: 1.5;
    }}
    .conclusion-box {{
        background: linear-gradient(135deg, rgba(16,32,51,0.96) 0%, rgba(38,120,216,0.94) 100%);
        color: white;
        border-radius: 24px;
        padding: 1.15rem 1.25rem;
        box-shadow: 0 18px 46px rgba(16,32,51,0.16);
        border: 1px solid rgba(255,255,255,0.14);
    }}
    .conclusion-title {{
        font-size: 0.85rem;
        text-transform: uppercase;
        letter-spacing: 0.14em;
        color: {SAND};
        margin-bottom: 0.6rem;
        font-weight: 700;
    }}
    .conclusion-text {{
        font-size: 1rem;
        line-height: 1.65;
    }}
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data
def load_flight_data() -> pd.DataFrame:
    cols = [
        "flight_date",
        "airport_code",
        "Carrier",
        "Dest",
        "Delayed",
        "Cancelled",
        "DepDelayMinutes",
        "dominant_delay_cause",
        "external_precipitation_flag",
        "cloud_cover",
    ]
    df = pd.read_parquet(SILVER_PATH, columns=cols)
    df["flight_date"] = pd.to_datetime(df["flight_date"])
    df["Delayed"] = df["Delayed"].astype(bool)
    df["Cancelled"] = df["Cancelled"].astype(bool)
    df["DepDelayMinutes"] = pd.to_numeric(df["DepDelayMinutes"], errors="coerce").fillna(0)
    df["month_label"] = df["flight_date"].dt.to_period("M").astype(str)
    df["route"] = df["airport_code"] + " -> " + df["Dest"]
    return df


def metric_card(title: str, value: str, note: str) -> None:
    st.markdown(
        f"""
        <div class="metric-card">
            <div class="metric-label">{title}</div>
            <div class="metric-value">{value}</div>
            <div class="metric-note">{note}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def panel_start(title: str, subtitle: str) -> None:
    st.markdown(
        f"""
        <div class="panel">
            <div class="panel-title">{title}</div>
            <div class="panel-sub">{subtitle}</div>
        """,
        unsafe_allow_html=True,
    )


def panel_end() -> None:
    st.markdown("</div>", unsafe_allow_html=True)


flights_df = load_flight_data()
min_date = flights_df["flight_date"].min().date()
max_date = flights_df["flight_date"].max().date()

with st.sidebar:
    st.markdown("## Filtres vols")
    st.markdown(
        """
        <div class="filter-box">
            <div class="small-note">
                Choisissez une période, des compagnies et des destinations.
                Tous les graphiques se mettent à jour automatiquement.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    airport = st.selectbox("Aéroport", sorted(flights_df["airport_code"].dropna().unique().tolist()), index=0)
    date_range = st.date_input("Période", value=(min_date, max_date), min_value=min_date, max_value=max_date)
    status = st.selectbox("Type de vols", ["Tous les vols", "Vols retardés", "Vols annulés", "Vols à l'heure"])

    airport_df = flights_df[flights_df["airport_code"] == airport]
    carriers = sorted(airport_df["Carrier"].dropna().unique().tolist())
    selected_carriers = st.multiselect("Compagnies", carriers, default=carriers[:5])
    destinations = sorted(airport_df["Dest"].dropna().unique().tolist())
    selected_destinations = st.multiselect("Destinations", destinations, default=destinations[:8])
    causes = sorted(airport_df["dominant_delay_cause"].dropna().unique().tolist())
    selected_causes = st.multiselect("Causes", causes, default=causes)
    meteo_mode = st.selectbox("Météo", ["Toutes conditions", "Avec précipitation", "Sans précipitation"])


start_date, end_date = (date_range if isinstance(date_range, tuple) and len(date_range) == 2 else (min_date, max_date))

filtered = flights_df[flights_df["airport_code"] == airport].copy()
filtered = filtered[(filtered["flight_date"].dt.date >= start_date) & (filtered["flight_date"].dt.date <= end_date)]

if selected_carriers:
    filtered = filtered[filtered["Carrier"].isin(selected_carriers)]
if selected_destinations:
    filtered = filtered[filtered["Dest"].isin(selected_destinations)]
if selected_causes:
    filtered = filtered[filtered["dominant_delay_cause"].isin(selected_causes)]

if status == "Vols retardés":
    filtered = filtered[filtered["Delayed"]]
elif status == "Vols annulés":
    filtered = filtered[filtered["Cancelled"]]
elif status == "Vols à l'heure":
    filtered = filtered[(~filtered["Delayed"]) & (~filtered["Cancelled"])]

if meteo_mode == "Avec précipitation":
    filtered = filtered[filtered["external_precipitation_flag"] == True]
elif meteo_mode == "Sans précipitation":
    filtered = filtered[filtered["external_precipitation_flag"] == False]

comparison_filtered = flights_df.copy()
comparison_filtered = comparison_filtered[(comparison_filtered["flight_date"].dt.date >= start_date) & (comparison_filtered["flight_date"].dt.date <= end_date)]
if selected_carriers:
    comparison_filtered = comparison_filtered[comparison_filtered["Carrier"].isin(selected_carriers)]
if selected_destinations:
    comparison_filtered = comparison_filtered[comparison_filtered["Dest"].isin(selected_destinations)]
if selected_causes:
    comparison_filtered = comparison_filtered[comparison_filtered["dominant_delay_cause"].isin(selected_causes)]

display_name = "Denver" if airport == "DEN" else "Phoenix"
benchmark_name = "Phoenix" if airport == "DEN" else "Denver"
benchmark_code = "PHX" if airport == "DEN" else "DEN"

total_flights = len(filtered)
delay_rate = filtered["Delayed"].mean() * 100 if total_flights else 0
cancel_rate = filtered["Cancelled"].mean() * 100 if total_flights else 0
avg_delay = filtered.loc[filtered["Delayed"], "DepDelayMinutes"].mean() if filtered["Delayed"].any() else 0
worst_month = filtered.groupby("month_label")["Delayed"].mean().mul(100).sort_values(ascending=False)
worst_month_label = worst_month.index[0] if len(worst_month) else "N/A"
best_carrier_series = filtered.groupby("Carrier")["Delayed"].mean().mul(100).sort_values()
best_carrier = best_carrier_series.index[0] if len(best_carrier_series) else "N/A"

monthly_summary = (
    filtered.groupby("month_label")
    .agg(total_flights=("airport_code", "size"), delayed_flights=("Delayed", "sum"))
    .reset_index()
    .sort_values("month_label")
)
monthly_summary = monthly_summary[monthly_summary["total_flights"] >= 30].copy()
monthly_summary["delay_rate_pct"] = (monthly_summary["delayed_flights"] / monthly_summary["total_flights"] * 100).fillna(0)

carrier_summary = (
    filtered.groupby("Carrier")
    .agg(total_flights=("Carrier", "size"), delayed_flights=("Delayed", "sum"))
    .reset_index()
)
carrier_summary["delay_rate_pct"] = (carrier_summary["delayed_flights"] / carrier_summary["total_flights"] * 100).fillna(0)
carrier_summary = carrier_summary[carrier_summary["total_flights"] >= 20].sort_values(
    ["delay_rate_pct", "total_flights"], ascending=[False, False]
).head(8)

cause_summary = (
    filtered.loc[filtered["Delayed"]]
    .groupby("dominant_delay_cause")
    .agg(total_delay_minutes=("DepDelayMinutes", "sum"))
    .reset_index()
    .sort_values("total_delay_minutes", ascending=False)
)

route_summary = (
    filtered.groupby("route")
    .agg(total_flights=("route", "size"), delayed_flights=("Delayed", "sum"))
    .reset_index()
)
route_summary["delay_rate_pct"] = (route_summary["delayed_flights"] / route_summary["total_flights"] * 100).fillna(0)
route_summary = route_summary[route_summary["total_flights"] >= 20].sort_values(
    ["delay_rate_pct", "total_flights"], ascending=[False, False]
).head(8)

top_destinations = (
    filtered.groupby("Dest")
    .agg(total_flights=("Dest", "size"), delayed_flights=("Delayed", "sum"), cancelled_flights=("Cancelled", "sum"))
    .reset_index()
)
top_destinations["delay_rate_pct"] = (top_destinations["delayed_flights"] / top_destinations["total_flights"] * 100).fillna(0)
top_destinations = top_destinations[top_destinations["total_flights"] >= 20].sort_values(
    ["total_flights", "delay_rate_pct"], ascending=[False, False]
).head(12)
top_destinations_display = top_destinations.rename(
    columns={
        "Dest": "Destination",
        "total_flights": "Nombre de vols",
        "delayed_flights": "Vols retardés",
        "cancelled_flights": "Vols annulés",
        "delay_rate_pct": "Taux de retard (%)",
    }
)

comparison_summary = (
    comparison_filtered.groupby(["airport_code", "month_label"])
    .agg(total_flights=("airport_code", "size"), delayed_flights=("Delayed", "sum"))
    .reset_index()
)
comparison_summary["delay_rate_pct"] = (comparison_summary["delayed_flights"] / comparison_summary["total_flights"] * 100).fillna(0)

benchmark_rate_series = comparison_filtered.loc[comparison_filtered["airport_code"] == benchmark_code, "Delayed"]
benchmark_rate = benchmark_rate_series.mean() * 100 if len(benchmark_rate_series) else 0
rate_gap = delay_rate - benchmark_rate

weather_display = (
    filtered.assign(
        weather_bucket=pd.cut(
            filtered["cloud_cover"],
            bins=[-1, 20, 50, 80, 100],
            labels=["0-20", "21-50", "51-80", "81-100"],
        )
    )
    .groupby(["weather_bucket", "external_precipitation_flag"], observed=False)
    .agg(total_flights=("airport_code", "size"), delayed_flights=("Delayed", "sum"))
    .reset_index()
)
weather_display = weather_display[weather_display["total_flights"] > 0].copy()
weather_display["delay_rate_pct"] = (weather_display["delayed_flights"] / weather_display["total_flights"] * 100).fillna(0)
weather_display["Condition pluie"] = weather_display["external_precipitation_flag"].map(
    {True: "Avec précipitation", False: "Sans précipitation"}
)
weather_display = weather_display.rename(
    columns={
        "weather_bucket": "Couverture nuageuse",
        "total_flights": "Nombre de vols",
        "delay_rate_pct": "Taux de retard (%)",
    }
)

main_cause = cause_summary.iloc[0]["dominant_delay_cause"] if len(cause_summary) else "aucune cause dominante"
main_destination = top_destinations.iloc[0]["Dest"] if len(top_destinations) else "aucune destination dominante"
comparison_text = (
    f"{display_name} a un taux de retard supérieur à {benchmark_name} de {abs(rate_gap):.1f} points."
    if rate_gap > 0
    else f"{display_name} a un taux de retard inférieur à {benchmark_name} de {abs(rate_gap):.1f} points."
)
if benchmark_rate == 0:
    comparison_text = "La comparaison avec l'autre aéroport n'est pas disponible sur cette sélection."

st.markdown(
    f"""
    <div class="topbar">
        <div class="topbar-grid">
            <div>
                <div class="eyebrow">Projet Data Engineering • Tableau de bord interactif</div>
                <div class="headline">Retards de vols à {display_name}</div>
                <div class="subline">
                    Les graphiques et tableaux ci-dessous sont pensés pour être simples à lire pendant la soutenance :
                    tendance mensuelle, compagnies, causes, destinations et comparaison avec {benchmark_name}.
                </div>
                <div class="badge-wrap">
                    <div class="badge">{total_flights:,} vols sélectionnés</div>
                    <div class="badge">Taux de retard : {delay_rate:.1f}%</div>
                    <div class="badge">Taux d'annulation : {cancel_rate:.1f}%</div>
                </div>
            </div>
            <div class="hero-note">
                <div class="hero-note-title">Objectif</div>
                <div class="hero-note-text">
                    L'idée est d'expliquer clairement où se situent les retards,
                    quelles causes reviennent le plus et comment {display_name} se compare à {benchmark_name}.
                </div>
            </div>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

st.markdown('<div class="section-label">KPI détaillés</div>', unsafe_allow_html=True)
col1, col2, col3, col4 = st.columns(4)
with col1:
    metric_card("Vols sélectionnés", f"{total_flights:,}".replace(",", " "), "Nombre total de vols après filtres.")
with col2:
    metric_card("Taux de retard", f"{delay_rate:.1f}%", "Part des vols retardés dans la sélection.")
with col3:
    metric_card("Pire mois", worst_month_label, "Mois où le taux de retard est le plus élevé.")
with col4:
    metric_card("Meilleure compagnie", best_carrier, "Compagnie avec le taux de retard le plus faible sur la sélection.")

col5, col6, col7, col8 = st.columns(4)
with col5:
    metric_card("Taux d'annulation", f"{cancel_rate:.1f}%", "Part des vols annulés.")
with col6:
    metric_card("Retard moyen", f"{0 if pd.isna(avg_delay) else avg_delay:.1f} min", "Retard moyen sur les vols retardés.")
with col7:
    metric_card(f"Taux {benchmark_name}", f"{benchmark_rate:.1f}%", f"Taux de retard observé sur {benchmark_name}.")
with col8:
    metric_card("Écart", f"{rate_gap:+.1f} pts", f"Différence de taux de retard entre {display_name} et {benchmark_name}.")

monthly_fig = px.line(
    monthly_summary,
    x="month_label",
    y="delay_rate_pct",
    markers=True,
    color_discrete_sequence=[BLUE],
)
monthly_fig.update_layout(
    margin=dict(l=10, r=10, t=10, b=10),
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(255,255,255,0)",
    xaxis_title="Mois",
    yaxis_title="Taux de retard (%)",
    font=dict(color=INK, family="Georgia"),
)
monthly_fig.update_yaxes(gridcolor="rgba(24,50,74,0.08)")
monthly_fig.update_xaxes(gridcolor="rgba(24,50,74,0.04)")

carrier_fig = px.bar(
    carrier_summary.sort_values("delay_rate_pct"),
    x="delay_rate_pct",
    y="Carrier",
    orientation="h",
    color_discrete_sequence=[BLUE],
)
carrier_fig.update_layout(
    margin=dict(l=10, r=10, t=10, b=10),
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(255,255,255,0)",
    xaxis_title="Taux de retard (%)",
    yaxis_title="",
    font=dict(color=INK, family="Georgia"),
    showlegend=False,
)

st.markdown('<div class="section-label">Lecture principale</div>', unsafe_allow_html=True)
left, right = st.columns([1.4, 1])
with left:
    panel_start("Évolution mensuelle des retards", "Courbe simple du taux de retard par mois.")
    if monthly_summary.empty:
        st.info("Pas assez de données pour afficher la courbe sur cette sélection.")
    else:
        st.plotly_chart(monthly_fig, width="stretch")
    panel_end()
with right:
    panel_start("Compagnies les plus touchées", "Lecture simple du taux de retard par compagnie.")
    if carrier_summary.empty:
        st.info("Pas assez de données pour comparer les compagnies.")
    else:
        st.plotly_chart(carrier_fig, width="stretch")
    panel_end()

comparison_fig = px.line(
    comparison_summary,
    x="month_label",
    y="delay_rate_pct",
    color="airport_code",
    markers=True,
    color_discrete_map={"DEN": BLUE, "PHX": CLAY},
)
comparison_fig.update_layout(
    margin=dict(l=10, r=10, t=10, b=10),
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(255,255,255,0)",
    xaxis_title="Mois",
    yaxis_title="Taux de retard (%)",
    font=dict(color=INK, family="Georgia"),
    legend_title_text="Aéroport",
)
comparison_fig.update_yaxes(gridcolor="rgba(24,50,74,0.08)")

st.markdown('<div class="section-label">Comparaison et destinations</div>', unsafe_allow_html=True)
left, right = st.columns([1.05, 1.25])
with left:
    panel_start(f"Comparaison {display_name} / {benchmark_name}", "Comparaison simple du taux de retard entre les deux aéroports.")
    st.plotly_chart(comparison_fig, width="stretch")
    panel_end()
with right:
    panel_start("Top destinations", "Tableau analytique des destinations les plus fréquentes dans la sélection.")
    if top_destinations_display.empty:
        st.info("Pas assez de données pour afficher les destinations.")
    else:
        st.dataframe(
            top_destinations_display[["Destination", "Nombre de vols", "Vols retardés", "Vols annulés", "Taux de retard (%)"]],
            width="stretch",
            hide_index=True,
        )
    panel_end()

cause_fig = px.bar(
    cause_summary,
    x="dominant_delay_cause",
    y="total_delay_minutes",
    color_discrete_sequence=[CLAY],
)
cause_fig.update_layout(
    margin=dict(l=10, r=10, t=10, b=10),
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(255,255,255,0)",
    xaxis_title="Cause",
    yaxis_title="Minutes totales de retard",
    font=dict(color=INK, family="Georgia"),
    showlegend=False,
)
cause_fig.update_yaxes(gridcolor="rgba(24,50,74,0.08)")

route_fig = px.bar(
    route_summary.sort_values("delay_rate_pct"),
    x="delay_rate_pct",
    y="route",
    orientation="h",
    color_discrete_sequence=[SKY],
)
route_fig.update_layout(
    margin=dict(l=10, r=10, t=10, b=10),
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(255,255,255,0)",
    xaxis_title="Taux de retard (%)",
    yaxis_title="",
    font=dict(color=INK, family="Georgia"),
    showlegend=False,
)

st.markdown('<div class="section-label">Analyse détaillée</div>', unsafe_allow_html=True)
left, right = st.columns([1, 1])
with left:
    panel_start("Causes principales", "Ce graphique montre quelles causes pèsent le plus dans la sélection.")
    if cause_summary.empty:
        st.info("Aucun vol retardé dans cette sélection.")
    else:
        st.plotly_chart(cause_fig, width="stretch")
    panel_end()
with right:
    panel_start("Routes les plus sensibles", "Top routes avec le taux de retard le plus élevé.")
    if route_summary.empty:
        st.info("Pas assez de données pour comparer les routes.")
    else:
        st.plotly_chart(route_fig, width="stretch")
    panel_end()

st.markdown('<div class="section-label">Conclusion automatique</div>', unsafe_allow_html=True)
st.markdown(
    f"""
    <div class="conclusion-box">
        <div class="conclusion-title">Synthèse</div>
        <div class="conclusion-text">
            Sur la sélection actuelle, <b>{display_name}</b> présente un taux de retard de <b>{delay_rate:.1f}%</b>.
            La cause principale observée est <b>{main_cause}</b> et la destination la plus fréquente est <b>{main_destination}</b>.
            {comparison_text}
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

st.markdown('<div class="section-label">Lecture météo</div>', unsafe_allow_html=True)
panel_start("Lecture météo", "Tableau élargi pour lire plus facilement l'effet météo sur la sélection.")
if weather_display.empty:
    st.info("Pas de données météo exploitables pour cette sélection.")
else:
    st.dataframe(
        weather_display[["Couverture nuageuse", "Condition pluie", "Nombre de vols", "Taux de retard (%)"]],
        width="stretch",
        hide_index=True,
    )
panel_end()

st.markdown('<div class="section-label">Détail des vols</div>', unsafe_allow_html=True)
detail = filtered[
    [
        "flight_date",
        "airport_code",
        "Carrier",
        "Dest",
        "Delayed",
        "Cancelled",
        "DepDelayMinutes",
        "dominant_delay_cause",
    ]
].copy()
detail = detail.rename(
    columns={
        "flight_date": "Date",
        "airport_code": "Origine",
        "Carrier": "Compagnie",
        "Dest": "Destination",
        "Delayed": "Retardé",
        "Cancelled": "Annulé",
        "DepDelayMinutes": "Retard départ (min)",
        "dominant_delay_cause": "Cause dominante",
    }
)
panel_start("Détail des vols filtrés", "Table simple pour voir un extrait concret des vols après filtres.")
st.dataframe(detail.head(300), width="stretch", hide_index=True)
panel_end()
