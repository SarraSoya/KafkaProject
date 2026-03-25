"""Create the Kibana dashboard described in the project guide."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request


KIBANA_URL = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")
ES_INDEX = os.getenv("ES_INDEX", "logs-metrics")
DATA_VIEW_TITLE = f"{ES_INDEX}*"
DATA_VIEW_NAME = ES_INDEX
TIME_FIELD = "window_start"
WAIT_SECONDS = int(os.getenv("KIBANA_SETUP_TIMEOUT", "120"))

LINE_ID = "log-monitoring-error-rate-line"
AREA_ID = "log-monitoring-total-logs-area"
BAR_ID = "log-monitoring-top-services-bar"
METRIC_ID = "log-monitoring-critical-alerts-metric"
DASHBOARD_ID = "log-monitoring-dashboard"


def request(method: str, path: str, payload: dict | None = None) -> dict:
    data = None
    headers = {"kbn-xsrf": "true"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(
        f"{KIBANA_URL}{path}",
        data=data,
        headers=headers,
        method=method,
    )
    with urllib.request.urlopen(req, timeout=20) as response:
        body = response.read().decode("utf-8")
        return json.loads(body) if body else {}


def wait_for_kibana() -> None:
    deadline = time.time() + WAIT_SECONDS
    while time.time() < deadline:
        try:
            status = request("GET", "/api/status")
            level = status.get("status", {}).get("overall", {}).get("level")
            if level in {"available", "degraded"}:
                return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Kibana API did not become ready in time.")


def get_or_create_data_view() -> str:
    try:
        views = request("GET", "/api/data_views")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Unable to list Kibana data views: HTTP {exc.code}") from exc

    for item in views.get("data_view", []):
        if item.get("title") == DATA_VIEW_TITLE:
            return item["id"]

    created = request(
        "POST",
        "/api/data_views/data_view",
        {
            "data_view": {
                "name": DATA_VIEW_NAME,
                "title": DATA_VIEW_TITLE,
                "timeFieldName": TIME_FIELD,
            }
        },
    )
    return created["data_view"]["id"]


def search_source(index_id: str, *, query: str = "", language: str = "kuery") -> str:
    return json.dumps(
        {
            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
            "query": {"query": query, "language": language},
            "filter": [],
        }
    )


def visualization_payload(
    *,
    title: str,
    vis_state: dict,
    index_id: str,
    query: str = "",
) -> dict:
    return {
        "attributes": {
            "title": title,
            "visState": json.dumps(vis_state),
            "uiStateJSON": "{}",
            "description": "",
            "version": 1,
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": search_source(index_id, query=query),
            },
        },
        "references": [
            {
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
                "id": index_id,
            }
        ],
    }


def upsert_saved_object(obj_type: str, obj_id: str, payload: dict) -> None:
    request("POST", f"/api/saved_objects/{obj_type}/{obj_id}?overwrite=true", payload)


def make_line_chart(index_id: str) -> dict:
    return visualization_payload(
        title="Taux d'erreurs par service",
        index_id=index_id,
        vis_state={
            "title": "Taux d'erreurs par service",
            "type": "line",
            "aggs": [
                {
                    "id": "1",
                    "enabled": True,
                    "type": "avg",
                    "schema": "metric",
                    "params": {"field": "error_rate"},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "date_histogram",
                    "schema": "segment",
                    "params": {
                        "field": "window_start",
                        "timeRange": {"from": "now-15m", "to": "now"},
                        "useNormalizedEsInterval": True,
                        "scaleMetricValues": False,
                        "interval": "auto",
                        "drop_partials": False,
                        "min_doc_count": 1,
                        "extended_bounds": {},
                    },
                },
                {
                    "id": "3",
                    "enabled": True,
                    "type": "terms",
                    "schema": "group",
                    "params": {
                        "field": "service",
                        "size": 10,
                        "order": "desc",
                        "orderBy": "1",
                    },
                },
            ],
            "params": {
                "type": "line",
                "grid": {"categoryLines": False},
                "categoryAxes": [
                    {
                        "id": "CategoryAxis-1",
                        "type": "category",
                        "position": "bottom",
                        "show": True,
                        "style": {},
                        "scale": {"type": "linear"},
                        "labels": {"show": True, "truncate": 100},
                        "title": {"text": "window_start"},
                    }
                ],
                "valueAxes": [
                    {
                        "id": "ValueAxis-1",
                        "name": "LeftAxis-1",
                        "type": "value",
                        "position": "left",
                        "show": True,
                        "style": {},
                        "scale": {"type": "linear", "mode": "normal"},
                        "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                        "title": {"text": "Avg error_rate"},
                    }
                ],
                "seriesParams": [
                    {
                        "show": True,
                        "type": "line",
                        "mode": "normal",
                        "data": {"label": "Avg error_rate", "id": "1"},
                        "valueAxis": "ValueAxis-1",
                        "drawLinesBetweenPoints": True,
                        "showCircles": True,
                    }
                ],
                "addLegend": True,
                "legendPosition": "right",
            },
        },
    )


def make_area_chart(index_id: str) -> dict:
    return visualization_payload(
        title="Volume de logs total",
        index_id=index_id,
        vis_state={
            "title": "Volume de logs total",
            "type": "area",
            "aggs": [
                {
                    "id": "1",
                    "enabled": True,
                    "type": "sum",
                    "schema": "metric",
                    "params": {"field": "total_logs"},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "date_histogram",
                    "schema": "segment",
                    "params": {
                        "field": "window_start",
                        "timeRange": {"from": "now-15m", "to": "now"},
                        "useNormalizedEsInterval": True,
                        "scaleMetricValues": False,
                        "interval": "auto",
                        "drop_partials": False,
                        "min_doc_count": 1,
                        "extended_bounds": {},
                    },
                },
            ],
            "params": {
                "type": "area",
                "grid": {"categoryLines": False},
                "categoryAxes": [
                    {
                        "id": "CategoryAxis-1",
                        "type": "category",
                        "position": "bottom",
                        "show": True,
                        "style": {},
                        "scale": {"type": "linear"},
                        "labels": {"show": True, "truncate": 100},
                        "title": {"text": "window_start"},
                    }
                ],
                "valueAxes": [
                    {
                        "id": "ValueAxis-1",
                        "name": "LeftAxis-1",
                        "type": "value",
                        "position": "left",
                        "show": True,
                        "style": {},
                        "scale": {"type": "linear", "mode": "normal"},
                        "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                        "title": {"text": "Sum total_logs"},
                    }
                ],
                "seriesParams": [
                    {
                        "show": True,
                        "type": "area",
                        "mode": "stacked",
                        "data": {"label": "Sum total_logs", "id": "1"},
                        "valueAxis": "ValueAxis-1",
                        "drawLinesBetweenPoints": True,
                        "showCircles": False,
                    }
                ],
                "addLegend": False,
                "legendPosition": "right",
            },
        },
    )


def make_bar_chart(index_id: str) -> dict:
    return visualization_payload(
        title="Erreurs vs warnings par service",
        index_id=index_id,
        vis_state={
            "title": "Erreurs vs warnings par service",
            "type": "histogram",
            "aggs": [
                {
                    "id": "1",
                    "enabled": True,
                    "type": "sum",
                    "schema": "metric",
                    "params": {"field": "error_count"},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "sum",
                    "schema": "metric",
                    "params": {"field": "warn_count"},
                },
                {
                    "id": "3",
                    "enabled": True,
                    "type": "terms",
                    "schema": "segment",
                    "params": {
                        "field": "service",
                        "size": 20,
                        "order": "asc",
                        "orderBy": "_key",
                        "missingBucket": False,
                        "otherBucket": False,
                    },
                },
            ],
            "params": {
                "type": "histogram",
                "grid": {"categoryLines": False},
                "categoryAxes": [
                    {
                        "id": "CategoryAxis-1",
                        "type": "category",
                        "position": "bottom",
                        "show": True,
                        "style": {},
                        "scale": {"type": "linear"},
                        "labels": {"show": True, "truncate": 100},
                        "title": {"text": "service"},
                    }
                ],
                "valueAxes": [
                    {
                        "id": "ValueAxis-1",
                        "name": "LeftAxis-1",
                        "type": "value",
                        "position": "left",
                        "show": True,
                        "style": {},
                        "scale": {"type": "linear", "mode": "normal"},
                        "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                        "title": {"text": "Nombre de logs"},
                    }
                ],
                "seriesParams": [
                    {
                        "show": True,
                        "type": "histogram",
                        "mode": "grouped",
                        "data": {"label": "Errors", "id": "1"},
                        "valueAxis": "ValueAxis-1",
                        "drawLinesBetweenPoints": True,
                        "showCircles": False,
                    },
                    {
                        "show": True,
                        "type": "histogram",
                        "mode": "grouped",
                        "data": {"label": "Warnings", "id": "2"},
                        "valueAxis": "ValueAxis-1",
                        "drawLinesBetweenPoints": True,
                        "showCircles": False,
                    }
                ],
                "addLegend": True,
                "legendPosition": "right",
            },
        },
    )


def make_metric(index_id: str) -> dict:
    return visualization_payload(
        title="Repartition des niveaux d'alerte",
        index_id=index_id,
        vis_state={
            "title": "Repartition des niveaux d'alerte",
            "type": "pie",
            "aggs": [
                {
                    "id": "1",
                    "enabled": True,
                    "type": "count",
                    "schema": "metric",
                    "params": {},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "terms",
                    "schema": "segment",
                    "params": {
                        "field": "alert_level",
                        "size": 10,
                        "order": "desc",
                        "orderBy": "1",
                        "missingBucket": False,
                        "otherBucket": False,
                    },
                }
            ],
            "params": {
                "isDonut": True,
                "addTooltip": True,
                "addLegend": True,
                "legendPosition": "right",
                "labels": {
                    "show": True,
                    "values": True,
                    "last_level": True,
                    "truncate": 100,
                },
            },
        },
    )


def create_visualizations(index_id: str) -> None:
    upsert_saved_object("visualization", LINE_ID, make_line_chart(index_id))
    upsert_saved_object("visualization", AREA_ID, make_area_chart(index_id))
    upsert_saved_object("visualization", BAR_ID, make_bar_chart(index_id))
    upsert_saved_object("visualization", METRIC_ID, make_metric(index_id))


def create_dashboard() -> None:
    panels = [
        {
            "version": "8.11.0",
            "type": "visualization",
            "gridData": {"x": 0, "y": 0, "w": 24, "h": 15, "i": "1"},
            "panelIndex": "1",
            "embeddableConfig": {},
            "panelRefName": "panel_0",
        },
        {
            "version": "8.11.0",
            "type": "visualization",
            "gridData": {"x": 24, "y": 0, "w": 24, "h": 15, "i": "2"},
            "panelIndex": "2",
            "embeddableConfig": {},
            "panelRefName": "panel_1",
        },
        {
            "version": "8.11.0",
            "type": "visualization",
            "gridData": {"x": 0, "y": 15, "w": 24, "h": 15, "i": "3"},
            "panelIndex": "3",
            "embeddableConfig": {},
            "panelRefName": "panel_2",
        },
        {
            "version": "8.11.0",
            "type": "visualization",
            "gridData": {"x": 24, "y": 15, "w": 24, "h": 15, "i": "4"},
            "panelIndex": "4",
            "embeddableConfig": {},
            "panelRefName": "panel_3",
        },
    ]

    payload = {
        "attributes": {
            "title": "Log Monitoring Dashboard",
            "description": "Dashboard Kibana genere a partir du guide du mini-projet 6.",
            "hits": 0,
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True, "syncTooltips": True}),
            "panelsJSON": json.dumps(panels),
            "timeRestore": True,
            "timeTo": "now",
            "timeFrom": "now-15m",
            "refreshInterval": {"pause": False, "value": 10000},
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"language": "kuery", "query": ""}, "filter": []})},
        },
        "references": [
            {"name": "panel_0", "type": "visualization", "id": LINE_ID},
            {"name": "panel_1", "type": "visualization", "id": AREA_ID},
            {"name": "panel_2", "type": "visualization", "id": BAR_ID},
            {"name": "panel_3", "type": "visualization", "id": METRIC_ID},
        ],
    }
    upsert_saved_object("dashboard", DASHBOARD_ID, payload)


def main() -> None:
    wait_for_kibana()
    index_id = get_or_create_data_view()
    create_visualizations(index_id)
    create_dashboard()
    print("Kibana dashboard created successfully.")
    print("Dashboard: Log Monitoring Dashboard")


if __name__ == "__main__":
    main()
