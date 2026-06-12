import http.client
import json
import time
import urllib.error
import urllib.request
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parent
CONFIG_FILE = PROJECT_DIR / "config.json"


def load_config():
    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        return json.load(file)


CONFIG = load_config()
KIBANA_URL = CONFIG["kibana_url"]
DATA_VIEW_ID = CONFIG["kibana_data_view_id"]
INDEX_PATTERN = CONFIG["elasticsearch_index"]
PASSENGER_DATA_VIEW_ID = CONFIG["kibana_passenger_data_view_id"]
PASSENGER_INDEX_PATTERN = CONFIG["elasticsearch_passenger_index"]
PAYMENT_DATA_VIEW_ID = CONFIG["kibana_payment_data_view_id"]
PAYMENT_INDEX_PATTERN = CONFIG["elasticsearch_payment_index"]
HOUR_DATA_VIEW_ID = CONFIG["kibana_hour_data_view_id"]
HOUR_INDEX_PATTERN = CONFIG["elasticsearch_hour_index"]
WEEKDAY_DATA_VIEW_ID = CONFIG["kibana_weekday_data_view_id"]
WEEKDAY_INDEX_PATTERN = CONFIG["elasticsearch_weekday_index"]
DAILY_REVENUE_DATA_VIEW_ID = CONFIG["kibana_daily_revenue_data_view_id"]
DAILY_REVENUE_INDEX_PATTERN = CONFIG["elasticsearch_daily_revenue_index"]
PICKUP_ZONE_DATA_VIEW_ID = CONFIG["kibana_pickup_zone_data_view_id"]
PICKUP_ZONE_INDEX_PATTERN = CONFIG["elasticsearch_pickup_zone_index"]
DROPOFF_ZONE_DATA_VIEW_ID = CONFIG["kibana_dropoff_zone_data_view_id"]
DROPOFF_ZONE_INDEX_PATTERN = CONFIG["elasticsearch_dropoff_zone_index"]


def kibana_request(method, path, payload=None):
    # Small wrapper around the Kibana API so the rest of the script can create
    # saved objects without repeating headers and JSON encoding.
    data = None
    headers = {
        "kbn-xsrf": "true",
        "Content-Type": "application/json",
    }

    if payload is not None:
        data = json.dumps(payload).encode("utf-8")

    request = urllib.request.Request(
        f"{KIBANA_URL}{path}",
        data=data,
        headers=headers,
        method=method,
    )

    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            if response.status == 204:
                return None
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8")
        raise RuntimeError(f"Kibana API error {error.code} for {method} {path}: {body}") from error


def wait_for_kibana():
    # Kibana can accept connections before it is fully ready. Retry startup
    # states such as 503 until saved-object APIs are usable.
    for _ in range(60):
        try:
            kibana_request("GET", "/api/status")
            return
        except RuntimeError as error:
            if "Kibana API error 503" not in str(error):
                raise
            time.sleep(2)
        except (
            ConnectionResetError,
            http.client.RemoteDisconnected,
            TimeoutError,
            urllib.error.URLError,
            urllib.error.HTTPError,
        ):
            time.sleep(2)

    raise RuntimeError("Kibana is not ready at http://localhost:5601")


def delete_saved_object(object_type, object_id):
    try:
        kibana_request("DELETE", f"/api/saved_objects/{object_type}/{object_id}")
    except RuntimeError as error:
        if "Kibana API error 404" not in str(error):
            raise


def delete_existing_kibana_objects():
    # Recreate generated objects on every run so dashboard changes are
    # reproducible and do not depend on manual Kibana edits.
    delete_saved_object("dashboard", "nyc-taxi-monthly-dashboard")
    delete_saved_object("dashboard", "nyc-taxi-vendor-dashboard")
    delete_saved_object("visualization", "nyc-taxi-passenger-count-chart")
    delete_saved_object("visualization", "nyc-taxi-payment-type-chart")
    delete_saved_object("visualization", "nyc-taxi-trips-by-hour-chart")
    delete_saved_object("visualization", "nyc-taxi-trips-by-weekday-chart")
    delete_saved_object("visualization", "nyc-taxi-daily-revenue-chart")
    delete_saved_object("visualization", "nyc-taxi-zone-route-chart")
    delete_saved_object("visualization", "nyc-taxi-top-pickup-zones-chart")
    delete_saved_object("visualization", "nyc-taxi-top-dropoff-zones-chart")
    delete_saved_object("visualization", "nyc-taxi-trip-count-by-vendor")
    delete_saved_object("visualization", "nyc-taxi-revenue-by-vendor")
    delete_saved_object("visualization", "nyc-taxi-vendor-summary-table")
    delete_saved_object("index-pattern", DATA_VIEW_ID)
    delete_saved_object("index-pattern", PASSENGER_DATA_VIEW_ID)
    delete_saved_object("index-pattern", PAYMENT_DATA_VIEW_ID)
    delete_saved_object("index-pattern", HOUR_DATA_VIEW_ID)
    delete_saved_object("index-pattern", WEEKDAY_DATA_VIEW_ID)
    delete_saved_object("index-pattern", DAILY_REVENUE_DATA_VIEW_ID)
    delete_saved_object("index-pattern", PICKUP_ZONE_DATA_VIEW_ID)
    delete_saved_object("index-pattern", DROPOFF_ZONE_DATA_VIEW_ID)


def create_data_view(data_view_id, index_pattern):
    # All aggregation documents include period_start, which lets the Kibana time
    # picker switch between processed months.
    kibana_request(
        "POST",
        "/api/data_views/data_view",
        {
            "data_view": {
                "id": data_view_id,
                "title": index_pattern,
                "timeFieldName": "period_start",
            },
            "override": True,
        },
    )


def search_source():
    return json.dumps({
        "query": {"query": "", "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    })


def create_visualization(saved_object_id, title, vis_state, data_view_id=DATA_VIEW_ID):
    kibana_request(
        "POST",
        f"/api/saved_objects/visualization/{saved_object_id}?overwrite=true",
        {
            "attributes": {
                "title": title,
                "description": "",
                "version": 1,
                "visState": json.dumps(vis_state),
                "uiStateJSON": "{}",
                "kibanaSavedObjectMeta": {
                    "searchSourceJSON": search_source(),
                },
            },
            "references": [
                {
                    "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                    "type": "index-pattern",
                    "id": data_view_id,
                }
            ],
        },
    )


def create_vega_visualization(saved_object_id, title, vega_spec):
    # Vega visuals are used because they were more reliable for these generated
    # monthly summary indices than the older Kibana aggregation chart format.
    kibana_request(
        "POST",
        f"/api/saved_objects/visualization/{saved_object_id}?overwrite=true",
        {
            "attributes": {
                "title": title,
                "description": "",
                "version": 1,
                "visState": json.dumps({
                    "title": title,
                    "type": "vega",
                    "params": {"spec": json.dumps(vega_spec)},
                    "aggs": [],
                }),
                "uiStateJSON": "{}",
                "kibanaSavedObjectMeta": {
                    "searchSourceJSON": json.dumps({
                        "query": {"query": "", "language": "kuery"},
                        "filter": [],
                    }),
                },
            },
            "references": [],
        },
    )


def metric_agg(agg_id, agg_type, field=None):
    agg = {
        "id": agg_id,
        "enabled": True,
        "type": agg_type,
        "schema": "metric",
        "params": {},
    }
    if field:
        agg["params"]["field"] = field
    return agg


def vendor_terms_agg(agg_id="2", schema="segment"):
    return {
        "id": agg_id,
        "enabled": True,
        "type": "terms",
        "schema": schema,
        "params": {
            "field": "vendor_name.keyword",
            "orderBy": "1",
            "order": "desc",
            "size": 10,
        },
    }


def create_passenger_count_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Trips by Passenger Count",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": PASSENGER_INDEX_PATTERN,
                "body": {
                    "size": 0,
                    "aggs": {
                        "passengers": {
                            "terms": {
                                "field": "passenger_count",
                                "size": 20,
                                "order": {"_key": "asc"},
                            },
                            "aggs": {
                                "trips": {
                                    "sum": {"field": "trip_count"}
                                }
                            },
                        }
                    },
                },
            },
            "format": {"property": "aggregations.passengers.buckets"},
        },
        "mark": {"type": "bar", "tooltip": True},
        "encoding": {
            "x": {
                "field": "key",
                "type": "ordinal",
                "sort": "ascending",
                "title": "Passenger count",
            },
            "y": {
                "field": "trips.value",
                "type": "quantitative",
                "title": "Number of trips",
            },
        },
    }

    create_vega_visualization("nyc-taxi-passenger-count-chart", "Trips by Passenger Count", vega_spec)


def create_payment_type_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Payment Type Distribution",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": PAYMENT_INDEX_PATTERN,
                "body": {"size": 100, "sort": [{"payment_type": {"order": "asc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "mark": {"type": "bar", "tooltip": True},
        "encoding": {
            "x": {"field": "_source.payment_type_label", "type": "nominal", "sort": None, "title": "Payment type"},
            "y": {"field": "_source.trip_count", "type": "quantitative", "title": "Number of trips"},
        },
    }
    create_vega_visualization("nyc-taxi-payment-type-chart", "Payment Type Distribution", vega_spec)


def create_trips_by_hour_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Trips by Pickup Hour",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": HOUR_INDEX_PATTERN,
                "body": {"size": 24, "sort": [{"pickup_hour": {"order": "asc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "mark": {"type": "bar", "tooltip": True},
        "encoding": {
            "x": {"field": "_source.pickup_hour", "type": "ordinal", "sort": "ascending", "title": "Pickup hour"},
            "y": {"field": "_source.trip_count", "type": "quantitative", "title": "Number of trips"},
        },
    }
    create_vega_visualization("nyc-taxi-trips-by-hour-chart", "Trips by Pickup Hour", vega_spec)


def create_trips_by_weekday_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Trips by Day of Week",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": WEEKDAY_INDEX_PATTERN,
                "body": {"size": 7, "sort": [{"day_of_week_order": {"order": "asc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "mark": {"type": "bar", "tooltip": True},
        "encoding": {
            "x": {"field": "_source.day_of_week", "type": "ordinal", "sort": None, "title": "Day of week"},
            "y": {"field": "_source.trip_count", "type": "quantitative", "title": "Number of trips"},
        },
    }
    create_vega_visualization("nyc-taxi-trips-by-weekday-chart", "Trips by Day of Week", vega_spec)


def create_daily_revenue_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Total Fare Revenue by Day",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": DAILY_REVENUE_INDEX_PATTERN,
                "body": {"size": 40, "sort": [{"pickup_date": {"order": "asc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "mark": {"type": "line", "point": True, "tooltip": True},
        "encoding": {
            "x": {"field": "_source.pickup_date", "type": "ordinal", "sort": None, "title": "Pickup date"},
            "y": {"field": "_source.total_fare_revenue", "type": "quantitative", "title": "Total fare revenue"},
        },
    }
    create_vega_visualization("nyc-taxi-daily-revenue-chart", "Total Fare Revenue by Day", vega_spec)


def create_top_pickup_zones_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Top Pickup Zones",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": PICKUP_ZONE_INDEX_PATTERN,
                "body": {"size": 20, "sort": [{"trip_count": {"order": "desc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "mark": {"type": "bar", "tooltip": True},
        "encoding": {
            "y": {"field": "_source.zone_name", "type": "nominal", "sort": "-x", "title": "Pickup zone"},
            "x": {"field": "_source.trip_count", "type": "quantitative", "title": "Number of trips"},
            "color": {"field": "_source.borough", "type": "nominal", "title": "Borough"},
        },
    }
    create_vega_visualization("nyc-taxi-top-pickup-zones-chart", "Top Pickup Zones", vega_spec)


def create_top_dropoff_zones_chart():
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Top Drop-off Zones",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": DROPOFF_ZONE_INDEX_PATTERN,
                "body": {"size": 20, "sort": [{"trip_count": {"order": "desc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "mark": {"type": "bar", "tooltip": True},
        "encoding": {
            "y": {"field": "_source.zone_name", "type": "nominal", "sort": "-x", "title": "Drop-off zone"},
            "x": {"field": "_source.trip_count", "type": "quantitative", "title": "Number of trips"},
            "color": {"field": "_source.borough", "type": "nominal", "title": "Borough"},
        },
    }
    create_vega_visualization("nyc-taxi-top-dropoff-zones-chart", "Top Drop-off Zones", vega_spec)


def create_vendor_table():
    # Vega does not have a native table mark, so this builds a compact two-column
    # text layout: vendor name and record count.
    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Records Provided by Vendor",
        "data": {
            "url": {
                "%context%": True,
                "%timefield%": "period_start",
                "index": INDEX_PATTERN,
                "body": {"size": 10, "sort": [{"record_count": {"order": "desc"}}]},
            },
            "format": {"property": "hits.hits"},
        },
        "transform": [
            {"calculate": "datum._source.vendor_name", "as": "vendor_name"},
            {"calculate": "datum._source.record_count", "as": "record_count_raw"},
            {"calculate": "format(datum._source.record_count, ',')", "as": "record_count"},
        ],
        "hconcat": [
            {
                "width": 360,
                "mark": {"type": "text", "align": "left", "baseline": "middle"},
                "encoding": {
                    "y": {
                        "field": "vendor_name",
                        "type": "nominal",
                        "sort": {"field": "record_count_raw", "order": "descending"},
                        "axis": None,
                    },
                    "text": {"field": "vendor_name"},
                },
            },
            {
                "width": 140,
                "mark": {"type": "text", "align": "right", "baseline": "middle"},
                "encoding": {
                    "y": {
                        "field": "vendor_name",
                        "type": "nominal",
                        "sort": {"field": "record_count_raw", "order": "descending"},
                        "axis": None,
                    },
                    "text": {"field": "record_count"},
                },
            },
        ],
    }

    create_vega_visualization("nyc-taxi-vendor-summary-table", "Records Provided by Vendor", vega_spec)


def panel(panel_id, visualization_id, title, x, y, w, h):
    return {
        "version": "8.13.4",
        "type": "visualization",
        "gridData": {"x": x, "y": y, "w": w, "h": h, "i": panel_id},
        "panelIndex": panel_id,
        "embeddableConfig": {},
        "panelRefName": f"panel_{panel_id}",
        "title": title,
        "id": visualization_id,
    }


def create_dashboard():
    # Grid positions are stored in Kibana units. The panels are arranged from
    # high-level distributions down to zone and vendor summaries.
    panels = [
        panel("1", "nyc-taxi-passenger-count-chart", "Trips by Passenger Count", 0, 0, 24, 15),
        panel("2", "nyc-taxi-payment-type-chart", "Payment Type Distribution", 24, 0, 24, 15),
        panel("3", "nyc-taxi-trips-by-hour-chart", "Trips by Pickup Hour", 0, 15, 24, 15),
        panel("4", "nyc-taxi-trips-by-weekday-chart", "Trips by Day of Week", 24, 15, 24, 15),
        panel("5", "nyc-taxi-daily-revenue-chart", "Total Fare Revenue by Day", 0, 30, 48, 15),
        panel("6", "nyc-taxi-top-pickup-zones-chart", "Top Pickup Zones", 0, 45, 24, 20),
        panel("7", "nyc-taxi-top-dropoff-zones-chart", "Top Drop-off Zones", 24, 45, 24, 20),
        panel("8", "nyc-taxi-vendor-summary-table", "Records Provided by Vendor", 0, 65, 48, 18),
    ]

    kibana_request(
        "POST",
        "/api/saved_objects/dashboard/nyc-taxi-monthly-dashboard?overwrite=true",
        {
            "attributes": {
                "title": "NYC Taxi Monthly Dashboard",
                "description": "Monthly taxi passenger-count and vendor summary statistics.",
                "panelsJSON": json.dumps(panels),
                "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True, "syncTooltips": True}),
                "version": 1,
                "timeRestore": True,
                "timeFrom": "2026-01-01T00:00:00.000Z",
                "timeTo": "2026-01-31T00:00:00.000Z",
                "kibanaSavedObjectMeta": {
                    "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []}),
                },
            },
            "references": [
                {"name": "panel_1", "type": "visualization", "id": "nyc-taxi-passenger-count-chart"},
                {"name": "panel_2", "type": "visualization", "id": "nyc-taxi-payment-type-chart"},
                {"name": "panel_3", "type": "visualization", "id": "nyc-taxi-trips-by-hour-chart"},
                {"name": "panel_4", "type": "visualization", "id": "nyc-taxi-trips-by-weekday-chart"},
                {"name": "panel_5", "type": "visualization", "id": "nyc-taxi-daily-revenue-chart"},
                {"name": "panel_6", "type": "visualization", "id": "nyc-taxi-top-pickup-zones-chart"},
                {"name": "panel_7", "type": "visualization", "id": "nyc-taxi-top-dropoff-zones-chart"},
                {"name": "panel_8", "type": "visualization", "id": "nyc-taxi-vendor-summary-table"},
            ],
        },
    )


def main():
    # Build the complete dashboard from code so the visual layer is repeatable
    # after Docker volume cleanup or a new local setup.
    wait_for_kibana()
    delete_existing_kibana_objects()
    create_data_view(DATA_VIEW_ID, INDEX_PATTERN)
    create_data_view(PASSENGER_DATA_VIEW_ID, PASSENGER_INDEX_PATTERN)
    create_data_view(PAYMENT_DATA_VIEW_ID, PAYMENT_INDEX_PATTERN)
    create_data_view(HOUR_DATA_VIEW_ID, HOUR_INDEX_PATTERN)
    create_data_view(WEEKDAY_DATA_VIEW_ID, WEEKDAY_INDEX_PATTERN)
    create_data_view(DAILY_REVENUE_DATA_VIEW_ID, DAILY_REVENUE_INDEX_PATTERN)
    create_data_view(PICKUP_ZONE_DATA_VIEW_ID, PICKUP_ZONE_INDEX_PATTERN)
    create_data_view(DROPOFF_ZONE_DATA_VIEW_ID, DROPOFF_ZONE_INDEX_PATTERN)
    create_passenger_count_chart()
    create_payment_type_chart()
    create_trips_by_hour_chart()
    create_trips_by_weekday_chart()
    create_daily_revenue_chart()
    create_top_pickup_zones_chart()
    create_top_dropoff_zones_chart()
    create_vendor_table()
    create_dashboard()
    print("Created Kibana data view, visualizations, and dashboard.")
    print(f"Open {KIBANA_URL}/app/dashboards#/view/nyc-taxi-monthly-dashboard")


if __name__ == "__main__":
    main()
