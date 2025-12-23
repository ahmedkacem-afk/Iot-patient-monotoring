import os
import pandas as pd
from pymongo import MongoClient
from dash import Dash, dcc, html, Input, Output
import plotly.express as px

# Mongo connection (host port is exposed on localhost:27017 by docker-compose)
MONGO_URI = os.getenv("MONGO_URI", "mongodb://root:root@localhost:27017")
DB_NAME = os.getenv("MONGO_DB", "health_db")

# Default metrics to list in the dropdown; add/remove as needed
# Must match metric_name values in MongoDB
DEFAULT_METRICS = [
    "Heart_Rate (bpm)",
    "Temperature (°C)",
    "Systolic_BP (mmHg)",
    "Diastolic_BP (mmHg)",
    "Battery_Level (%)",
    "Target_Heart_Rate",
    "Target_Blood_Pressure"
]

# Thresholds for highlighting emergency triggers
EMERGENCY_THRESHOLDS = {
    "Heart_Rate (bpm)": {"max": 100},
    "Systolic_BP (mmHg)": {"max": 140},
    "Diastolic_BP (mmHg)": {"max": 90},
    "Temperature (°C)": {"max": 38.5},
}


def get_client():
    return MongoClient(MONGO_URI)


def load_metric_windows(limit=300):
    with get_client() as client:
        coll = client[DB_NAME]["metric_windows_all"]
        docs = list(coll.find({}, {"_id": 0}).sort("window_end", -1).limit(limit))
        if not docs:
            # Fallback to metric_windows if combined collection is empty
            coll = client[DB_NAME]["metric_windows"]
            docs = list(coll.find({}, {"_id": 0}).sort("window_end", -1).limit(limit))
    if not docs:
        return pd.DataFrame()
    df = pd.DataFrame(docs)
    for col_name in ["window_start", "window_end", "processed_at"]:
        if col_name in df.columns:
            df[col_name] = pd.to_datetime(df[col_name])
    return df


def load_merged_snapshots(limit=400):
    with get_client() as client:
        coll = client[DB_NAME]["merged_snapshots"]
        docs = list(coll.find({}, {"_id": 0}).sort("timestamp", -1).limit(limit))
    return docs


def flatten_snapshots(docs):
    rows = []
    for doc in docs:
        ts = doc.get("timestamp")
        patient = doc.get("patient_id")
        status = doc.get("status", "normal")
        metrics = doc.get("metrics") or {}
        for metric_name, metric_data in metrics.items():
            value = metric_data.get("value") if isinstance(metric_data, dict) else None
            unit = metric_data.get("unit") if isinstance(metric_data, dict) else None
            rows.append({
                "timestamp": pd.to_datetime(ts) if ts else None,
                "patient_id": patient,
                "status": status,
                "metric_name": metric_name,
                "value": value,
                "unit": unit
            })
    return pd.DataFrame(rows)


def empty_figure(title="No data yet"):
    fig = px.line()
    fig.update_layout(title=title, template="plotly_white")
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    return fig


def find_triggered_metrics(metrics):
    triggered = []
    for name, rule in EMERGENCY_THRESHOLDS.items():
        if name not in metrics:
            continue
        data = metrics.get(name, {}) or {}
        val = data.get("value")
        try:
            val_num = float(val)
        except (TypeError, ValueError):
            continue
        if "max" in rule and val_num > rule["max"]:
            triggered.append((name, val_num, data.get("unit", ""), ">", rule["max"]))
        if "min" in rule and val_num < rule["min"]:
            triggered.append((name, val_num, data.get("unit", ""), "<", rule["min"]))
    return triggered


def render_emergency_panel(emergency_docs):
    if not emergency_docs:
        return html.Div(
            [
                html.Div("Emergency Patients", style={"fontWeight": 700, "color": "#0f172a"}),
                html.Div("No active emergencies", style={"color": "#475569", "fontSize": "13px"}),
            ],
            style={
                "padding": "14px 16px",
                "borderRadius": "14px",
                "background": "#fff",
                "boxShadow": "0 6px 18px rgba(15,23,42,0.08)",
            },
        )

    latest_by_patient = {}
    for doc in emergency_docs:
        pid = doc.get("patient_id", "UNKNOWN")
        ts = doc.get("timestamp")
        if pid not in latest_by_patient or ts > latest_by_patient[pid].get("timestamp", ""):
            latest_by_patient[pid] = doc

    cards = []
    sorted_emergencies = sorted(latest_by_patient.items(), key=lambda x: x[1].get("timestamp", ""), reverse=True)
    for patient_id, doc in sorted_emergencies:
        ts = doc.get("timestamp", "-")
        metrics = doc.get("metrics") or {}
        triggered = find_triggered_metrics(metrics)
        metric_lines = []
        for name, data in metrics.items():
            val = data.get("value") if isinstance(data, dict) else None
            unit = data.get("unit") if isinstance(data, dict) else ""
            if val is not None:
                highlight = any(t[0] == name for t in triggered)
                metric_lines.append((name, val, unit, highlight))
        cards.append(
            html.Div(
                [
                    html.Div(
                        [
                            html.Div("EMERGENCY", style={"fontSize": "11px", "color": "#b91c1c", "fontWeight": 800}),
                            html.Div(patient_id, style={"fontSize": "17px", "fontWeight": 700, "color": "#111827"}),
                            html.Div(ts, style={"fontSize": "12px", "color": "#6b7280"}),
                        ],
                    ),
                    html.Ul(
                        [
                            html.Li(
                                f"{name}: {val} {unit}".strip(),
                                style={
                                    "marginBottom": "2px",
                                    "color": "#b91c1c" if highlight else "#0f172a",
                                    "fontWeight": 700 if highlight else 400,
                                },
                            )
                            for name, val, unit, highlight in metric_lines[:6]
                        ],
                        style={"paddingLeft": "16px", "margin": "8px 0 0 0", "fontSize": "13px"},
                    ),
                ],
                style={
                    "border": "1px solid #fecdd3",
                    "background": "linear-gradient(135deg, #fff1f2 0%, #ffe4e6 100%)",
                    "borderRadius": "14px",
                    "padding": "12px 14px",
                    "boxShadow": "0 8px 22px rgba(244,63,94,0.18)",
                },
            )
        )

    return html.Div(
        [
            html.Div("Emergency Patients", style={"fontWeight": 700, "color": "#0f172a", "marginBottom": "8px"}),
            html.Div(
                cards,
                style={
                    "display": "grid",
                    "gridTemplateColumns": "repeat(auto-fill, minmax(240px, 1fr))",
                    "gap": "12px",
                },
            ),
        ],
        style={
            "padding": "14px 16px",
            "borderRadius": "16px",
            "background": "#fff",
            "boxShadow": "0 10px 24px rgba(15,23,42,0.12)",
        },
    )


app = Dash(__name__, title="Patient Health Dashboard")
app.layout = html.Div(
    [
        html.H2("Patient Health Dashboard", style={"margin": "0", "color": "#0f172a"}),
        html.Div(
            [
                html.Div(
                    [
                        html.Div("Live Metrics", style={"fontSize": "13px", "color": "#0f172a99"}),
                        html.Div("5s refresh • Kafka → MongoDB", style={"fontSize": "12px", "color": "#475569"}),
                    ],
                ),
                html.Div(
                    [
                        html.Label("Metric", style={"fontWeight": 600, "color": "#0f172a"}),
                        dcc.Dropdown(
                            id="metric-dropdown",
                            options=[{"label": m, "value": m} for m in DEFAULT_METRICS],
                            value=DEFAULT_METRICS[0],
                            clearable=False,
                            style={"minWidth": "260px"},
                        ),
                    ],
                    style={"display": "flex", "gap": "12px", "alignItems": "center"},
                ),
            ],
            style={
                "display": "flex",
                "justifyContent": "space-between",
                "alignItems": "center",
                "gap": "24px",
                "padding": "14px 16px",
                "borderRadius": "14px",
                "background": "linear-gradient(120deg, #eef2ff 0%, #e0f2fe 100%)",
                "boxShadow": "0 6px 18px rgba(15,23,42,0.08)",
            },
        ),
        dcc.Tabs(
            id="tabs",
            value="dashboard",
            children=[
                dcc.Tab(label="Dashboard", value="dashboard"),
                dcc.Tab(label="Emergency", value="emergency"),
            ],
            style={"marginTop": "12px"},
        ),
        dcc.Interval(id="refresh", interval=5_000, n_intervals=0),
        html.Div(
            [
                html.Div(
                    [
                        dcc.Graph(id="live-metrics"),
                        dcc.Graph(id="windowed-metrics"),
                        html.Div(id="stats-card", style={"marginTop": "8px", "fontSize": "14px", "color": "#0f172a"}),
                    ],
                    id="dashboard-area",
                    style={"display": "grid", "gridTemplateColumns": "1fr", "gap": "14px"},
                ),
                html.Div(id="emergency-area", children=[html.Div(id="emergency-panel")]),
            ],
            style={"marginTop": "16px"},
        ),
    ],
    style={
        "padding": "18px",
        "fontFamily": "'Inter', 'Segoe UI', sans-serif",
        "background": "#f8fafc",
        "color": "#0f172a",
    },
)


@app.callback(
    Output("live-metrics", "figure"),
    Output("windowed-metrics", "figure"),
    Output("stats-card", "children"),
    Output("emergency-panel", "children"),
    Output("dashboard-area", "style"),
    Output("emergency-area", "style"),
    Input("refresh", "n_intervals"),
    Input("metric-dropdown", "value"),
    Input("tabs", "value"),
)
def update_charts(_, metric, tab):
    try:
        # Live merged snapshots chart
        snapshots = load_merged_snapshots()
        df_snap = flatten_snapshots(snapshots)
        
        emergencies = [doc for doc in snapshots if doc.get("status") == "emergency"] if snapshots else []
        emergency_view = render_emergency_panel(emergencies)

        if not df_snap.empty:
            df_snap = df_snap[df_snap["metric_name"] == metric]
            df_snap = df_snap.dropna(subset=["value"])
        
        if df_snap.empty:
            live_fig = empty_figure(f"No data for metric: {metric}")
        else:
            df_snap = df_snap.sort_values("patient_id")
            live_fig = px.scatter(
                df_snap,
                x="patient_id",
                y="value",
                color="status",
                hover_data=["unit", "timestamp"],
                title=f"Live {metric} (merged snapshots - by patient)",
                template="plotly_white",
                size_max=10,
            )
            live_fig.update_traces(marker=dict(line=dict(width=0.5, color="#0f172a")), selector=dict(mode="markers"))
            live_fig.update_layout(legend_title_text="Status", margin=dict(t=60, l=10, r=10, b=10))
            live_fig.update_xaxes(title="Patient ID")
            live_fig.update_yaxes(title=f"Value ({df_snap['unit'].iloc[0] if not df_snap.empty else ''})")

        # Windowed aggregate chart
        df_win = load_metric_windows()
        
        if not df_win.empty:
            df_win = df_win[df_win["metric_name"] == metric]
            for col_name in ["avg_value", "min_value", "max_value"]:
                if col_name in df_win.columns:
                    df_win[col_name] = pd.to_numeric(df_win[col_name], errors="coerce")
            df_win = df_win.dropna(subset=["avg_value"])
            if not df_win.empty and "window_end" in df_win.columns:
                df_win = df_win.sort_values("window_end").groupby("patient_id", as_index=False).tail(1)

        if df_win.empty:
            window_fig = empty_figure(f"No windowed data for metric: {metric}")
            stats_text = f"No data found for metric: {metric}"
        else:
            df_win = df_win.sort_values("patient_id")
            df_win["err_plus"] = df_win["max_value"] - df_win["avg_value"]
            df_win["err_minus"] = df_win["avg_value"] - df_win["min_value"]
            window_fig = px.bar(
                df_win,
                x="patient_id",
                y="avg_value",
                color="status",
                error_y="err_plus",
                error_y_minus="err_minus",
                hover_data=["window_start", "window_end", "min_value", "max_value", "sample_count", "unit"],
                title=f"Latest 5s Window Avg {metric} (per patient)",
                template="plotly_white",
            )
            window_fig.update_layout(margin=dict(t=60, l=10, r=10, b=10))
            window_fig.update_xaxes(title="Patient ID")
            window_fig.update_yaxes(title=f"Average Value ({df_win['unit'].iloc[0] if not df_win.empty else ''})")
            latest = df_win.iloc[-1]
            stats_text = (
                f"Latest window ({latest['window_start']} → {latest['window_end']}): "
                f"avg={latest['avg_value']:.2f} {latest.get('unit', '')}, "
                f"min={latest['min_value']:.2f}, max={latest['max_value']:.2f}, "
                f"samples={latest['sample_count']}"
            )

        dash_style = {"display": "grid", "gridTemplateColumns": "1fr", "gap": "14px"} if tab == "dashboard" else {"display": "none"}
        emerg_style = {} if tab == "emergency" else {"display": "none"}

        return live_fig, window_fig, stats_text, emergency_view, dash_style, emerg_style
    
    except Exception as e:
        error_text = f"Error: {str(e)}"
        dash_style = {"display": "grid", "gridTemplateColumns": "1fr", "gap": "14px"} if tab == "dashboard" else {"display": "none"}
        emerg_style = {} if tab == "emergency" else {"display": "none"}
        return empty_figure(error_text), empty_figure(error_text), error_text, render_emergency_panel([]), dash_style, emerg_style


def main():
    port = int(os.getenv("PORT", "8050"))
    print(f"Dash app running at http://127.0.0.1:{port}")
    app.run(host="0.0.0.0", port=port, debug=True)


if __name__ == "__main__":
    main()
