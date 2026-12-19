"""
Live dashboard for the smart bus pipeline.

Reads the two CSV files written by spark/bus_analytics.py
(corridor_stats.csv and data_quality.csv) and redraws every few seconds.
Never talks to Kafka or Spark directly.
"""
import os
from datetime import datetime

import altair as alt
import pandas as pd
import streamlit as st
from google.api_core.exceptions import GoogleAPIError, NotFound

from data_source import load_bigquery_results, load_csv

DATA_DIR = os.environ.get("DATA_DIR", "/data")
STATS_CSV = os.path.join(DATA_DIR, "corridor_stats.csv")
QUALITY_CSV = os.path.join(DATA_DIR, "data_quality.csv")
BQ_PROJECT = os.environ.get("BQ_PROJECT")
BQ_DATASET = os.environ.get("BQ_DATASET")

st.set_page_config(page_title="Smart Bus Analytics", layout="wide")


@st.cache_data(ttl=5)
def cached_bigquery_results(project, dataset):
    return load_bigquery_results(project, dataset)


# ---------------- sidebar (static widgets, set once per page load) ----------------
st.sidebar.header("Settings")
refresh_label = st.sidebar.selectbox("Auto-refresh", ["Off", "2 s", "5 s", "10 s"], index=2)
run_every = None if refresh_label == "Off" else int(refresh_label.split()[0])
show_latest = st.sidebar.checkbox("Include the newest window (still filling up)", value=False)
include_zero = st.sidebar.checkbox('Include corridor "0" (probably idle/unassigned buses)',
                                   value=False)
top_n = st.sidebar.slider("Corridors in the speed chart (busiest first)", 3, 10, 5)
extra_text = st.sidebar.text_input("Add corridors to the speed chart", placeholder="e.g. 5H, 8E")
min_buses = st.sidebar.slider("Min. buses for the slowest-corridor ranking", 1, 10, 3)
extra_corridors = [c.strip() for c in extra_text.split(",") if c.strip()]

st.title("Smart Bus Analytics")
st.caption("Transjakarta GPS data replayed through Kafka and processed by Spark Structured "
           "Streaming. Speeds are km/h.")


@st.fragment(run_every=run_every)
def dashboard():
    updated = None
    if BQ_DATASET:
        if not BQ_PROJECT:
            st.error("BQ_PROJECT must be set when BQ_DATASET is configured.")
            return
        try:
            stats, quality, updated = cached_bigquery_results(BQ_PROJECT, BQ_DATASET)
        except NotFound:
            st.info("Waiting for Spark to create the BigQuery output tables.")
            return
        except GoogleAPIError as exc:
            st.error("Could not load analytics from BigQuery: %s" % exc)
            return
    else:
        stats = load_csv(STATS_CSV, dtype={"corridor": str},
                         parse_dates=["window_start", "window_end"])
        quality = load_csv(QUALITY_CSV, parse_dates=["window_start", "window_end"])

    if stats is None or stats.empty:
        st.info("Waiting for Spark results. Start the Spark job and the producer; "
                "this page updates by itself.")
        return

    stats["valid"] = stats["readings"] - stats["invalid_readings"]
    starts = sorted(stats["window_start"].unique())
    latest = pd.Timestamp(starts[-1])

    # Charts leave out the newest window by default: it is still filling up and
    # would look like a sudden drop.
    drop_newest = (not show_latest) and len(starts) >= 2
    base = stats[stats["window_start"] < latest] if drop_newest else stats
    shown = base if include_zero else base[base["corridor"] != "0"]

    # ---------------- headline numbers (always all data) ----------------
    total = int(stats["readings"].sum())
    bad = int(stats["invalid_readings"].sum())
    quality_available = quality is not None and not quality.empty
    gap_count = int(quality["flagged"].sum()) if quality_available else None
    if updated is None and not BQ_DATASET:
        updated = datetime.fromtimestamp(os.path.getmtime(STATS_CSV))

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Readings processed", f"{total:,}")
    c2.metric("Invalid readings", f"{bad:,}", f"{100.0 * bad / total:.2f}% of all",
              delta_color="off")
    c3.metric("Corridors seen", int(stats["corridor"].nunique()))
    c4.metric("Newest window starts", latest.strftime("%H:%M"))
    c5.metric("Data-gap windows", "Unavailable" if gap_count is None else gap_count)
    st.caption("Data time: %s to %s | Results file last updated %s"
               % (pd.Timestamp(starts[0]).strftime("%Y-%m-%d %H:%M"),
                  pd.Timestamp(stats["window_end"].max()).strftime("%H:%M"),
                  "unknown" if updated is None else pd.Timestamp(updated).strftime("%H:%M:%S")))

    # ---------------- row 1: speed over time | slowest corridors ----------------
    left, right = st.columns(2)

    with left:
        st.subheader("Average speed per corridor")
        ranked = shown.groupby("corridor")["readings"].sum().sort_values(ascending=False)
        chosen = list(ranked.index[:top_n])
        for c in extra_corridors:
            if c in set(shown["corridor"]) and c not in chosen:
                chosen.append(c)
        speed = shown[shown["corridor"].isin(chosen)]
        if speed.empty:
            st.write("No data yet.")
        else:
            chart = alt.Chart(speed).mark_line(point=True).encode(
                x=alt.X("window_start:T", title="Window start"),
                y=alt.Y("avg_speed:Q", title="Average speed"),
                color=alt.Color("corridor:N", title="Corridor"),
                tooltip=["window_start:T", "corridor:N", "avg_speed:Q",
                         "active_buses:Q", "readings:Q"],
            )
            st.altair_chart(chart, width="stretch")

    with right:
        ref = base["window_start"].max() if len(base) else latest
        st.subheader("Slowest corridors, window starting %s" % pd.Timestamp(ref).strftime("%H:%M"))
        snap = shown[(shown["window_start"] == ref) & (shown["active_buses"] >= min_buses)]
        snap = snap.dropna(subset=["avg_speed"]).nsmallest(10, "avg_speed")
        if snap.empty:
            st.write("No corridor with at least %d buses in this window." % min_buses)
        else:
            bars = alt.Chart(snap).mark_bar().encode(
                x=alt.X("avg_speed:Q", title="Average speed"),
                y=alt.Y("corridor:N", sort="x", title="Corridor"),
                tooltip=["corridor:N", "avg_speed:Q", "active_buses:Q", "readings:Q"],
            )
            st.altair_chart(bars, width="stretch")
        st.caption("Includes buses that are stopped, so very low values often mean parked "
                   "buses, not traffic.")

    # ---------------- row 2: slow share | readings per window ----------------
    left, right = st.columns(2)

    def slow_share(d):
        g = d.groupby("window_start")[["slow_readings", "valid"]].sum()
        return 100.0 * g["slow_readings"] / g["valid"]

    with left:
        st.subheader("Share of slow readings (speed below 5)")
        share = pd.DataFrame({
            "Assigned corridors": slow_share(base[base["corridor"] != "0"]),
            'Corridor "0"': slow_share(base[base["corridor"] == "0"]),
        })
        st.line_chart(share, y_label="% of readings")

    with right:
        st.subheader("Readings per window (all corridors)")
        totals = base.groupby("window_start", as_index=False)["readings"].sum()
        gap_starts = (
            [] if not quality_available
            else list(quality.loc[quality["flagged"] == 1, "window_start"])
        )
        line = alt.Chart(totals).mark_line().encode(
            x=alt.X("window_start:T", title="Window start"),
            y=alt.Y("readings:Q", title="Readings"),
        )
        gaps = alt.Chart(totals[totals["window_start"].isin(gap_starts)]).mark_point(
            color="red", size=120, filled=True).encode(x="window_start:T", y="readings:Q")
        st.altair_chart(line + gaps, width="stretch")
        st.caption("Red points: windows flagged as data gaps.")

    # ---------------- data quality ----------------
    st.subheader("Data quality")
    if not quality_available:
        st.warning("Data-quality results are not available yet.")
    elif gap_count == 0:
        st.success("No data gaps detected so far (checked once a window is complete).")
    else:
        st.warning("%d window(s) had unusually few readings compared with the recent "
                   "median." % gap_count)
        flagged = quality[quality["flagged"] == 1].copy()
        flagged["percent_of_normal"] = (flagged["ratio"] * 100).round(0)
        st.dataframe(flagged[["window_start", "window_end", "readings",
                              "baseline_median", "percent_of_normal"]], hide_index=True)

    with st.expander("About these numbers"):
        st.write(
            "- Windows are 5 minutes long, based on each reading's own timestamp.\n"
            "- Invalid readings: speed above 100, position outside a rough box around "
            "Jakarta, or missing values.\n"
            "- Active buses is an approximate distinct count.\n"
            "- Corridor \"0\" is the largest group; its meaning is not documented "
            "(probably buses with no corridor assigned).\n"
            "- The newest window is hidden by default because it is still filling up."
        )


dashboard()
