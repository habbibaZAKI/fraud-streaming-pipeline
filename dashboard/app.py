"""
Real-time fraud monitoring dashboard (Streamlit).

Reads the predictions written by the Spark streaming job from MongoDB and
refreshes automatically: KPIs, live traffic, risk breakdowns, data-driven
insights with corrective actions, and the latest alerts.
"""
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud_db")
BLOCK_T = float(os.getenv("BLOCK_THRESHOLD", "0.9"))
REVIEW_T = float(os.getenv("REVIEW_THRESHOLD", "0.5"))

NAVY, RED, AMBER, GREEN, GREY = "#1F3A5F", "#D64545", "#E8A33D", "#3C9D5D", "#8A94A6"
RISK_COLORS = {"HIGH": RED, "MEDIUM": AMBER, "LOW": GREEN}

st.set_page_config(page_title="Real-Time Fraud Monitor", page_icon="🛡️", layout="wide")
st.markdown("""
<style>
  .block-container {padding-top: 1.2rem; padding-bottom: 1rem;}
  div[data-testid="stMetric"] {background: #F5F7FA; border: 1px solid #E3E8EF; border-radius: 10px; padding: 10px 14px;}
  div[data-testid="stMetricLabel"] p {font-size: 0.82rem; color: #4A5568 !important;}
  div[data-testid="stMetricValue"] {font-size: 1.65rem; color: #1F2937 !important;}
  .insight, .insight * {color: #1F2937 !important;}
  .insight span.a {color: #1F3A5F !important;}
  .insight {border-left: 5px solid #1F3A5F; background: #F5F7FA; border-radius: 6px; padding: 9px 12px; margin-bottom: 8px;}
  .insight.alert {border-left-color: #D64545; background: #FDF1F1;}
  .insight.warn {border-left-color: #E8A33D; background: #FFF8EC;}
  .insight.ok {border-left-color: #3C9D5D; background: #EFF8F2;}
  .insight b.t {display: block; margin-bottom: 2px;}
  .insight span.a {color: #1F3A5F; font-weight: 600;}
  .live {display:inline-block; width:10px; height:10px; border-radius:50%; background:#D64545; margin-right:6px;
         animation: pulse 1.2s infinite;}
  @keyframes pulse {0%{opacity:1} 50%{opacity:.25} 100%{opacity:1}}
</style>""", unsafe_allow_html=True)


@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)[MONGO_DB]


def load(window_min):
    q = {} if window_min is None else {"processed_at": {"$gte": datetime.now(timezone.utc) - timedelta(minutes=window_min)}}
    cur = get_db()["predictions"].find(q).sort("processed_at", -1).limit(60_000)
    df = pd.DataFrame(list(cur))
    if df.empty:
        return df
    for c in ["processed_at", "produced_at", "event_time"]:
        if c in df:
            df[c] = pd.to_datetime(df[c], utc=True)
    df["flagged"] = df["risk_level"].isin(["HIGH", "MEDIUM"])
    df["blocked"] = df["risk_level"].eq("HIGH")
    return df


def pct(x):
    return f"{x:.1%}"


def compact(x):
    return f"{x / 1e6:.1f}M" if x >= 1e6 else f"{x / 1e3:.1f}K" if x >= 1e4 else f"{x:,.0f}"


def rate_by(df, col, min_n=30):
    g = (df.groupby(col, dropna=False)
           .agg(transactions=("transaction_id", "size"), alert_rate=("flagged", "mean"),
                avg_risk=("fraud_probability", "mean"), fraud_rate=("is_fraud", "mean"))
           .reset_index())
    g[col] = g[col].fillna("unknown")
    return g[g.transactions >= min_n].sort_values("alert_rate", ascending=False)


def insights(df):
    """Data-driven insights, each paired with a corrective action."""
    out = []
    now = df["processed_at"].max()
    recent = df[df.processed_at >= now - pd.Timedelta(seconds=30)]
    older = df[df.processed_at < now - pd.Timedelta(seconds=30)]
    if len(recent) >= 30 and len(older) >= 100:
        r_now, r_base = recent.flagged.mean(), older.flagged.mean()
        if r_base > 0 and r_now / r_base >= 2.5:
            hot = recent[recent.flagged]
            ctry = ", ".join(hot.merchant_country.value_counts().head(2).index)
            cat = hot.merchant_category.value_counts().index[0] if len(hot) else "-"
            out.append(("alert", f"Fraud spike: alert rate {pct(r_now)} in the last 30 s ({r_now / r_base:.1f}× normal)",
                        f"Attack pattern: {ctry} · {cat} · online. Action: temporarily force OTP on all foreign online "
                        f"payments, notify the fraud team, block the merchants involved."))
    b = (df.set_index("processed_at").resample("10s").agg(n=("flagged", "size"), f=("flagged", "mean")))
    b = b[b.n >= 20]
    if len(b) >= 6 and not out:
        base = b.f.median()
        hot = b[b.f >= max(3 * base, 0.6)]
        if len(hot):
            t = hot.index.max()
            mins = (now - t).total_seconds() / 60
            seg = df[(df.processed_at >= t) & (df.processed_at < t + pd.Timedelta(seconds=10)) & df.flagged]
            ctry = ", ".join(seg.merchant_country.value_counts().head(2).index)
            out.append(("alert", f"Fraud campaign detected {mins:.0f} min ago ({hot.f.max():.0%} of payments flagged vs "
                                 f"{base:.0%} normally)",
                        f"Pattern: {ctry} · online · new devices. Action: auto-escalated to the fraud team; OTP enforced "
                        f"for foreign online payments until the alert rate is back to normal."))

    def compare(mask, label, action, min_ratio=2.0):
        a, b = df[mask], df[~mask]
        if len(a) >= 30 and len(b) >= 30 and b.flagged.mean() > 0:
            ratio = a.flagged.mean() / b.flagged.mean()
            if ratio >= min_ratio:
                out.append(("warn", f"{label}: alert rate {pct(a.flagged.mean())} vs {pct(b.flagged.mean())} ({ratio:.1f}× higher)",
                            action))
    compare(df.merchant_country.ne("EG"), "Foreign merchants",
            "Enforce 3-D Secure / OTP on every foreign card-not-present payment.")
    compare(df.is_new_device.eq(1), "New devices",
            "Step-up authentication on the first payment from a new device; bind trusted devices.")
    compare(df.txn_count_24h.ge(5), "High velocity (≥ 5 txns / 24 h)",
            "Velocity rule: hold the 6th transaction in 24 h for review; temporary card limit.")
    compare(df.is_night.eq(1), "Night-time payments (00:00–05:59)",
            "Lower night-time limits and send an instant SMS confirmation for online payments.")
    cats = rate_by(df, "merchant_category")
    if len(cats):
        top = cats.iloc[0]
        out.append(("warn", f"Riskiest category: {top.merchant_category} (alert rate {pct(top.alert_rate)})",
                    f"Add a manual-review queue for {top.merchant_category} purchases above 3× the customer's average."))
    lab = df.dropna(subset=["is_fraud"])
    if len(lab) >= 200 and lab.is_fraud.sum() > 0:
        prec = lab[lab.blocked].is_fraud.mean() if lab.blocked.any() else 0
        rec = lab[lab.is_fraud == 1].flagged.mean()
        kind = "ok" if prec >= 0.6 and rec >= 0.8 else "warn"
        act = ("Model healthy: keep thresholds." if kind == "ok" else
               "Tune thresholds: raise the block threshold if precision is low, lower it if recall is low; retrain on recent labels.")
        out.append((kind, f"Model check vs confirmed labels: blocked precision {pct(prec)}, fraud caught {pct(rec)}", act))
    return out


def card(kind, title, action):
    st.markdown(f'<div class="insight {kind}"><b class="t">{title}</b><span class="a">→ </span>{action}</div>',
                unsafe_allow_html=True)


# ------------------------------------------------------------------ sidebar
with st.sidebar:
    st.header("⚙️ Controls")
    window_label = st.selectbox("Time window", ["Last 5 min", "Last 15 min", "Last 60 min", "All data"], index=1)
    window = {"Last 5 min": 5, "Last 15 min": 15, "Last 60 min": 60, "All data": None}[window_label]
    refresh = st.slider("Refresh every (s)", 2, 30, 3)
    st.caption(f"Risk tiers: **HIGH** ≥ {BLOCK_T} → block · **MEDIUM** ≥ {REVIEW_T} → OTP · else approve")
    st.caption("Pipeline: Producer → Kafka → Spark Structured Streaming + MLlib (GBT) → MongoDB → this dashboard")


@st.fragment(run_every=refresh)
def live():
    try:
        df = load(window)
    except Exception as e:
        st.error(f"Cannot reach MongoDB at {MONGO_URI}: {e}")
        return
    head_l, head_r = st.columns([3, 1])
    head_l.markdown(f"## <span class='live'></span>Real-Time Fraud Monitor", unsafe_allow_html=True)
    head_r.markdown(f"<div style='text-align:right;color:{GREY};padding-top:14px'>updated "
                    f"{datetime.now():%H:%M:%S} · {window_label}</div>", unsafe_allow_html=True)
    if df.empty:
        st.info("Waiting for transactions… start the producer and the Spark job.")
        return

    now = df.processed_at.max()
    last_min = df[df.processed_at >= now - pd.Timedelta(seconds=60)]
    fraud_blocked = df[df.blocked & df.is_fraud.eq(1)]
    k = st.columns(7)
    k[0].metric("Transactions", compact(len(df)))
    k[1].metric("Throughput / s", f"{len(last_min) / 60:.1f}")
    k[2].metric("Flagged", f"{df.flagged.sum():,}", f"{df.flagged.mean():.0%} of traffic", delta_color="off")
    k[3].metric("Blocked", f"{df.blocked.sum():,}")
    k[4].metric("Fraud $ stopped", "$" + compact(fraud_blocked.amount.sum()))
    lab = df[df.is_fraud.eq(1)]
    k[5].metric("Fraud caught", pct(lab.flagged.mean()) if len(lab) else "–")
    k[6].metric("Avg latency", f"{df.latency_ms.median() / 1000:.1f} s" if "latency_ms" in df else "–")

    st.markdown("#### 💡 Insights & corrective actions")
    ins = insights(df) or [("ok", "No unusual pattern detected", "Keep monitoring.")]
    cols = st.columns(3)
    for i, (kind, title, action) in enumerate(ins[:6]):
        with cols[i % 3]:
            card(kind, title, action)

    # live traffic + decisions
    ts = (df.set_index("processed_at").resample("10s")
            .agg(transactions=("transaction_id", "size"), flagged=("flagged", "sum"), blocked=("blocked", "sum"))
            .reset_index())
    left, right = st.columns([2.1, 1])
    with left:
        fig = go.Figure()
        fig.add_bar(x=ts.processed_at, y=ts.transactions, name="Transactions", marker_color="#C9D6E8")
        fig.add_scatter(x=ts.processed_at, y=ts.flagged, name="Flagged", mode="lines", line=dict(color=AMBER, width=2.5))
        fig.add_scatter(x=ts.processed_at, y=ts.blocked, name="Blocked", mode="lines", line=dict(color=RED, width=2.5))
        fig.update_layout(title="Live traffic (per 10 s)", height=320, margin=dict(l=10, r=10, t=40, b=10),
                          legend=dict(orientation="h", y=1.12, x=1, xanchor="right"), plot_bgcolor="white")
        st.plotly_chart(fig, use_container_width=True)
    with right:
        dec = df.groupby("action").agg(n=("transaction_id", "size"), amount=("amount", "sum")).reset_index()
        order = {"Approve": GREEN, "Step-up auth (OTP)": AMBER, "BLOCK & call customer": RED}
        f = px.pie(dec, names="action", values="n", hole=0.55, color="action", color_discrete_map=order)
        f.update_traces(textinfo="percent", textposition="inside", sort=False)
        f.update_layout(title="Decisions taken", height=320, margin=dict(l=10, r=10, t=50, b=10),
                        legend=dict(orientation="h", y=-0.08))
        st.plotly_chart(f, use_container_width=True)

    # breakdowns
    c1, c2, c3 = st.columns(3)
    for col, title, box in [("merchant_country", "Alert rate by country", c1),
                            ("merchant_category", "Alert rate by category", c2),
                            ("channel", "Alert rate by channel", c3)]:
        g = rate_by(df, col, min_n=10).head(8).sort_values("alert_rate")
        f = px.bar(g, x="alert_rate", y=col, orientation="h", text=g.alert_rate.map(pct),
                   hover_data={"transactions": True, "alert_rate": ":.1%"}, color="alert_rate",
                   color_continuous_scale=["#C9D6E8", RED])
        f.update_layout(title=title, height=280, margin=dict(l=10, r=10, t=40, b=10), coloraxis_showscale=False,
                        xaxis_tickformat=".0%", xaxis_title=None, yaxis_title=None, plot_bgcolor="white")
        box.plotly_chart(f, use_container_width=True)

    c4, c5 = st.columns(2)
    hours = rate_by(df, "hour", min_n=5).sort_values("hour")
    f = px.bar(hours, x="hour", y="alert_rate", color="alert_rate", color_continuous_scale=["#C9D6E8", RED])
    f.update_layout(title="Alert rate by hour of day (simulated clock)", height=280, coloraxis_showscale=False,
                    yaxis_title="alert rate", xaxis_title="hour",
                    yaxis_tickformat=".0%", margin=dict(l=10, r=10, t=40, b=10), plot_bgcolor="white")
    c4.plotly_chart(f, use_container_width=True)
    top_c = (df[df.flagged].groupby("customer_id")
               .agg(alerts=("transaction_id", "size"), max_risk=("fraud_probability", "max"), amount=("amount", "sum"))
               .sort_values(["alerts", "max_risk"], ascending=False).head(8).reset_index())
    with c5:
        st.markdown("**Customers with most alerts** → freeze card / contact")
        st.dataframe(top_c, hide_index=True, use_container_width=True, height=250,
                     column_config={"max_risk": st.column_config.ProgressColumn("max risk", min_value=0, max_value=1, format="%.2f"),
                                    "amount": st.column_config.NumberColumn("amount", format="$%.0f")})

    st.markdown("#### 🚨 Latest alerts")
    alerts = df[df.flagged].sort_values("processed_at", ascending=False).head(15)
    show = alerts[["processed_at", "transaction_id", "customer_id", "amount", "merchant_category", "channel",
                   "merchant_country", "fraud_probability", "risk_level", "action", "is_fraud"]].copy()
    show["processed_at"] = show.processed_at.dt.strftime("%H:%M:%S")
    show = show.rename(columns={"is_fraud": "confirmed_fraud", "processed_at": "time"})
    show = show.drop(columns=["transaction_id"])
    st.dataframe(show.style.map(lambda v: f"color:{RISK_COLORS.get(v, 'inherit')};font-weight:600", subset=["risk_level"]),
                 use_container_width=True, hide_index=True, height=300,
                 column_config={"amount": st.column_config.NumberColumn(format="$%.2f"),
                                "fraud_probability": st.column_config.ProgressColumn("fraud prob.", min_value=0, max_value=1, format="%.2f"),
                                "confirmed_fraud": st.column_config.CheckboxColumn("confirmed fraud"),
                                "customer_id": st.column_config.NumberColumn(format="%d")})
    st.download_button("⬇️ Export window as CSV (Power BI / Excel)", df.drop(columns=["_id"], errors="ignore").to_csv(index=False),
                       file_name="fraud_predictions.csv", mime="text/csv")


live()
