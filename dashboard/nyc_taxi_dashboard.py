r"""NYC Taxi Pipeline — January 2025 report dashboard.

Place this script in <project>/dashboard/nyc_taxi_dashboard.py.
Run with: .\.venv\Scripts\python.exe -m streamlit run dashboard/nyc_taxi_dashboard.py
All data comes from existing reports; the dashboard never writes to databases.
"""

from pathlib import Path
import re

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
ANALYTICS = REPORTS / "analytics"

COLORS = ["#0891B2", "#0F766E", "#F59E0B", "#6366F1"]
DB_COLORS = {"PostGIS": "#0891B2", "MongoDB": "#0F766E"}
MODE_COLORS = {"Without index": "#94A3B8", "With index": "#0891B2"}

st.set_page_config(page_title="NYC Taxi | Pipeline Analytics", page_icon="🚕", layout="wide")


def read_csv(path, required=()):
    """Read a snapshot without caching so Refresh always uses current files."""
    if not path.exists():
        return None
    try:
        frame = pd.read_csv(path)
    except (OSError, ValueError, pd.errors.ParserError) as exc:
        st.warning(f"Could not read {path.name}: {exc}")
        return None
    missing = set(required) - set(frame.columns)
    if missing:
        st.warning(f"{path.name}: missing columns {', '.join(sorted(missing))}")
        return None
    return frame


def first(frame, name, default=None):
    if frame is None or frame.empty or name not in frame.columns:
        return default
    return frame.iloc[0][name]


def number(value, decimals=0, prefix="", suffix=""):
    try:
        value = float(value)
        if pd.isna(value):
            return "—"
        return f"{prefix}{value:,.{decimals}f}{suffix}"
    except (TypeError, ValueError):
        return "—"


def truth(value):
    return str(value).strip().lower() in {"true", "passed", "1", "yes"}


def plot(fig, height=340):
    fig.update_layout(
        height=height,
        margin=dict(l=10, r=12, t=35, b=10),
        legend_title_text="",
        font=dict(size=13),
    )
    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": True})


def find_column(frame, names):
    return next((name for name in names if name in frame.columns), None)


st.title("🚕 NYC Taxi Pipeline")
st.caption("January 2025 · Yellow Taxi · Report-based analytics")

with st.sidebar:
    st.header("Pipeline")
    st.markdown("**Kafka → Spark / Sedona → PostGIS & MongoDB**")
    st.caption("DolphinScheduler · Kepler.gl")
    st.divider()
    st.caption("Historical analysis · January 2025")
    st.caption("Report-based snapshot · Not live monitoring")
    st.button("Refresh reports", use_container_width=True)

if not REPORTS.is_dir():
    st.error("Reports directory not found. Place this script inside the dashboard folder of NYC_Taxi_Pipeline.")
    st.stop()

# Load the exact columns from the project's reports.
quality = read_csv(REPORTS / "quality_metrics.csv", ["metric", "value"])
errors = read_csv(REPORTS / "error_distribution.csv", ["error_type", "count", "percentage"])
performance = read_csv(REPORTS / "performance_metrics.csv",
                       ["database", "measured_trips", "min_latency_ms", "avg_latency_ms",
                        "median_latency_ms", "p95_latency_ms", "max_latency_ms"])
benchmark = read_csv(REPORTS / "query_benchmark.csv",
                     ["database", "mode", "matching_trips", "avg_time_ms",
                      "median_time_ms", "min_time_ms", "max_time_ms"])
latency = read_csv(REPORTS / "trip_latency.csv",
                   ["trip_id", "postgis_latency_ms", "mongodb_latency_ms"])
rejected = read_csv(REPORTS / "rejected_trips.csv",
                    ["trip_id", "error_reason", "partition", "offset"])
business = read_csv(ANALYTICS / "business_kpis.csv", ["total_trips"])
daily = read_csv(ANALYTICS / "daily_activity.csv")
hourly = read_csv(ANALYTICS / "hourly_activity.csv")
producer = read_csv(REPORTS / "producer_metrics.csv",
                    ["selected_trips", "delivered_messages", "failed_messages",
                     "pending_messages", "ingestion_time_seconds", "throughput_msg_per_second"])

q = {} if quality is None else dict(zip(quality["metric"], quality["value"]))


def qnum(key):
    try:
        return float(q[key])
    except (KeyError, TypeError, ValueError):
        return None


raw = qnum("raw_messages")
clean = qnum("clean_messages")
processed = qnum("processed_messages")
bad = qnum("rejected_messages")
stored = first(business, "total_trips")

metric_cols = st.columns(4)
metric_cols[0].metric("Raw Kafka messages", number(raw))
metric_cols[1].metric("Unique stored trips", number(stored))
metric_cols[2].metric("Rejected messages", number(bad))
metric_cols[3].metric("Enrichment rate", number(qnum("enrichment_rate"), 2, suffix="%"))
st.caption("Kafka counts include the intentional duplicate replay when it is present; business KPIs count stored trips.")

overview, quality_tab, performance_tab, storage = st.tabs(
    ["Business overview", "Data quality", "Performance", "Storage consistency"]
)

with overview:
    st.subheader("Business indicators")
    if business is None or business.empty:
        st.warning("Run analytics/export_analytics.py to generate business KPIs.")
    else:
        for group in [
            [("Passengers", "total_passengers", 0, "", ""),
             ("Recorded fare revenue", "total_fare_revenue_usd", 2, "$", ""),
             ("Average fare", "avg_fare_usd", 2, "$", ""),
             ("Total distance", "total_distance_km", 2, "", " km")],
            [("Average distance", "avg_distance_km", 2, "", " km"),
             ("Average duration", "avg_duration_minutes", 2, "", " min"),
             ("Average trip speed", "avg_speed_kmh", 2, "", " km/h"),
             ("Mean fare per km", "avg_fare_per_km", 2, "$", "/km")],
        ]:
            for column, (label, key, decimals, prefix, suffix) in zip(st.columns(4), group):
                column.metric(label, number(first(business, key), decimals, prefix, suffix))
        st.caption("Fare revenue is the sum of recorded fares, not net profit. Indicators describe the stored sample, not all NYC trips.")

    st.subheader("Taxi activity over time")
    for label, frame, date_names in [
        ("Daily activity", daily, ["pickup_date", "trip_date", "date", "day", "activity_date"]),
        ("Hourly activity", hourly, ["pickup_hour", "hour", "hour_of_day", "trip_hour"]),
    ]:
        if frame is None or frame.empty:
            continue
        x = find_column(frame, date_names)
        y = find_column(frame, ["trip_count", "total_trips", "trips", "count", "number_of_trips", "num_trips"])
        if x and y:
            graph = frame[[x, y]].copy().sort_values(x)
            fig = px.bar(graph, x=x, y=y, title=label, color_discrete_sequence=[COLORS[0]],
                         labels={x: label.split()[0], y: "Trips"})
            plot(fig, 300)
        else:
            # Never assume an unverified column is trip count.
            st.markdown(f"**{label}**")
            st.dataframe(frame, hide_index=True, use_container_width=True)


with quality_tab:
    st.subheader("Data quality and validation")
    if quality is None:
        st.warning("Run quality/quality_metrics.py to generate quality metrics.")
    else:
        a, b, c = st.columns(3)
        a.metric("Acceptance rate", number(qnum("acceptance_rate"), 2, suffix="%"))
        b.metric("Rejection rate", number(qnum("rejection_rate"), 2, suffix="%"))
        c.metric("Enrichment rate", number(qnum("enrichment_rate"), 2, suffix="%"))
        left, right = st.columns(2)
        with left:
            if clean is not None and bad is not None:
                split = pd.DataFrame({"Outcome": ["Accepted", "Rejected"], "Messages": [clean, bad]})
                plot(px.pie(split, names="Outcome", values="Messages", hole=.62,
                            color="Outcome", color_discrete_map={"Accepted": "#0F766E", "Rejected": "#F59E0B"},
                            title="Validation outcomes"))
        with right:
            counts = pd.DataFrame({"Stage": ["Raw", "Clean", "Processed", "Rejected"],
                                   "Messages": [raw, clean, processed, bad]}).dropna()
            plot(px.bar(counts, x="Stage", y="Messages", text_auto=True,
                        color_discrete_sequence=[COLORS[0]], title="Kafka stage counts"))
        st.markdown("**Message consistency checks**")
        for key, label in [("raw_consistency", "Raw = Clean + Rejected"), ("processed_consistency", "Clean = Processed")]:
            if key not in q:
                st.info(f"{label}: no saved result")
            elif truth(q[key]):
                st.success(f"{label}: PASSED")
            else:
                st.error(f"{label}: FAILED")

    st.subheader("Rejection reasons")
    if errors is not None and not errors.empty:
        error_chart = errors.sort_values("count")
        plot(px.bar(error_chart, x="count", y="error_type", orientation="h", text="count",
                    hover_data=["percentage"], labels={"count": "Violations", "error_type": "Validation rule"},
                    color_discrete_sequence=[COLORS[2]]))
        st.caption("Percentages use rejected trips as the denominator. One trip can violate multiple rules, so percentages may sum above 100%.")
        st.dataframe(errors, use_container_width=True, hide_index=True)
    if rejected is not None:
        with st.expander(f"Inspect rejected records ({len(rejected):,})"):
            st.dataframe(rejected, use_container_width=True, hide_index=True)
            st.download_button("Download rejected trips CSV", rejected.to_csv(index=False),
                               "rejected_trips.csv", mime="text/csv")


with performance_tab:
    st.subheader("Pipeline performance")
    if producer is not None and not producer.empty:
        p1, p2, p3, p4 = st.columns(4)
        p1.metric("Producer throughput", number(first(producer, "throughput_msg_per_second"), 2, suffix=" msg/s"))
        p2.metric("Ingestion duration", number(first(producer, "ingestion_time_seconds"), 2, suffix=" s"))
        p3.metric("Delivered", number(first(producer, "delivered_messages")))
        p4.metric("Failed", number(first(producer, "failed_messages")))
        st.caption("Producer benchmark recorded during the original sample ingestion, before the duplicate replay.")
    else:
        st.caption("Optional: save the original producer benchmark in reports/producer_metrics.csv to display throughput.")
    if performance is not None and not performance.empty:
        for column, (_, record) in zip(st.columns(len(performance)), performance.iterrows()):
            column.metric(f"{record['database']} mean latency", number(record["avg_latency_ms"] / 1000, 2, suffix=" s"))
            column.caption(f"{number(record['measured_trips'])} measured trips")
        melted = performance.melt(id_vars="database", value_vars=["avg_latency_ms", "median_latency_ms", "p95_latency_ms"],
                                  var_name="Statistic", value_name="Latency (s)")
        melted["Latency (s)"] /= 1000
        melted["Statistic"] = melted["Statistic"].map({"avg_latency_ms": "Mean", "median_latency_ms": "Median", "p95_latency_ms": "P95"})
        plot(px.bar(melted, x="Statistic", y="Latency (s)", color="database", barmode="group",
                    color_discrete_map=DB_COLORS, labels={"database": "Database"},
                    title="End-to-end latency comparison"))
        st.caption("End-to-end latency includes Kafka, micro-batch processing and storage. It is not an isolated database benchmark.")
        st.dataframe(performance, hide_index=True, use_container_width=True)
    if latency is not None and not latency.empty:
        samples = latency.melt(id_vars="trip_id", value_vars=["postgis_latency_ms", "mongodb_latency_ms"],
                               var_name="Database", value_name="Latency (s)")
        samples["Database"] = samples["Database"].map({"postgis_latency_ms": "PostGIS", "mongodb_latency_ms": "MongoDB"})
        samples["Latency (s)"] /= 1000
        plot(px.box(samples, x="Database", y="Latency (s)", color="Database", color_discrete_map=DB_COLORS,
                    title="Latency distribution", points="outliers"))

    st.subheader("Database index benchmark")
    if benchmark is not None and not benchmark.empty:
        plot(px.bar(benchmark, x="database", y="median_time_ms", color="mode", barmode="group",
                    color_discrete_map=MODE_COLORS,
                    labels={"database": "Database", "median_time_ms": "Median query time (ms)", "mode": "Index mode"},
                    title="Median query time: without vs. with index"))
        speedups = []
        for database, records in benchmark.groupby("database"):
            times = records.groupby("mode")["median_time_ms"].median()
            before, after = times.get("Without index"), times.get("With index")
            if before is not None and after is not None and after > 0:
                speedups.append((database, before / after))
        if speedups:
            for column, (database, ratio) in zip(st.columns(len(speedups)), speedups):
                column.metric(f"{database} median speedup", f"{ratio:.2f}×")
        st.dataframe(benchmark, hide_index=True, use_container_width=True)
        st.caption("These are small-sample query timings. Median speedup does not prove that indexes always improve runtime.")


with storage:
    st.subheader("Storage consistency and duplicate prevention")
    verification = REPORTS / "storage_verification.txt"
    if verification.exists():
        raw_bytes = verification.read_bytes()
        report = raw_bytes.decode("utf-16" if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig", errors="replace")

        def extract(label):
            match = re.search(rf"^\s*{re.escape(label)}\s*:\s*(\d+)", report, flags=re.MULTILINE)
            return int(match.group(1)) if match else None

        pg = extract("PostGIS trips")
        mongo = extract("MongoDB trips")
        matched = extract("Matching trips")
        duplicates = extract("Duplicate trip IDs")
        only_mongo = extract("Only in MongoDB")
        only_pg = extract("Only in PostGIS")
        columns = st.columns(4)
        columns[0].metric("PostGIS trips", number(pg))
        columns[1].metric("MongoDB trips", number(mongo))
        columns[2].metric("Matching trip IDs", number(matched))
        columns[3].metric("MongoDB duplicate IDs", number(duplicates))
        confirmed = (None not in (pg, mongo, matched, duplicates, only_mongo, only_pg)
                     and pg == mongo == matched and duplicates == only_mongo == only_pg == 0
                     and "ALL STORAGE TESTS PASSED" in report)
        if confirmed:
            st.success("Saved verification confirms both databases contain matching trip IDs, with no reported duplicates or unmatched trips.")
        else:
            st.warning("The saved verification could not confirm every consistency check. Review the output below.")
        if stored is not None and pg is not None and float(stored) != pg:
            st.warning("Business and verification snapshots disagree. Regenerate reports after ingestion is complete.")
        with st.expander("Saved storage verification output", expanded=True):
            st.code(report, language=None)
    else:
        st.info("To show verified database counts, save the output of mongodb/verify_storage.py as reports/storage_verification.txt.")
    if latency is not None:
        st.metric("Unique trips with matched latency records", number(latency["trip_id"].nunique()))
    if processed is not None and stored is not None:
        st.metric("Processed messages minus stored trips", number(processed - float(stored)))
        st.caption("A gap can result from duplicate prevention; it is not by itself proof that every duplicate was handled correctly.")

    st.divider()
    st.markdown("**Geospatial visualization**")
    map_file = ROOT / "visualization" / "maps" / "nyc_taxi_2025_kepler.json"
    if map_file.is_file():
        st.caption("Open the saved JSON in Kepler.gl to restore all map layers, datasets and temporal filters.")
        st.download_button("Download Kepler.gl map JSON", map_file.read_bytes(), map_file.name, mime="application/json")
    else:
        st.caption("Saved Kepler.gl map not found in visualization/maps.")
    st.markdown("[Open Kepler.gl](https://kepler.gl/demo)")
