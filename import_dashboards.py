#!/usr/bin/env python3
"""
Import Grafana dashboards via the Grafana HTTP API.
Uses /api/dashboards/import which correctly handles __inputs substitution
so community dashboards with ${DS_PROMETHEUS} are resolved properly.

Run after:
    kubectl port-forward svc/grafana 3000:3000 -n control-tower

Usage:
    python import_dashboards.py [dashboard.json ...]
    # defaults to all grafana-*-dashboard.json in current directory
"""
import glob
import json
import sys
import urllib.request
import urllib.error
import base64

GRAFANA_URL = "http://localhost:3000"
GRAFANA_USER = "admin"
GRAFANA_PASS = "admin"

DS_TYPE_TO_NAME = {
    "prometheus": "Prometheus",
    "loki": "Loki",
    "jaeger": "Jaeger",
}


def _headers():
    creds = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASS}".encode()).decode()
    return {"Authorization": f"Basic {creds}", "Content-Type": "application/json"}


def _get(path):
    req = urllib.request.Request(f"{GRAFANA_URL}{path}", headers=_headers())
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read())


def _post(path, payload):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{GRAFANA_URL}{path}", data=data, headers=_headers(), method="POST"
    )
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read())


def _delete(path):
    req = urllib.request.Request(
        f"{GRAFANA_URL}{path}", headers=_headers(), method="DELETE"
    )
    try:
        with urllib.request.urlopen(req) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError:
        pass


def get_datasource_uid(name):
    try:
        ds = _get(f"/api/datasources/name/{urllib.request.quote(name)}")
        return ds["uid"]
    except urllib.error.HTTPError:
        print(f"    WARNING: datasource '{name}' not found")
        return None


def build_inputs(dashboard):
    """
    Build the inputs array for /api/dashboards/import by resolving
    every __inputs entry to its actual datasource UID.
    """
    inputs = []
    for inp in dashboard.get("__inputs", []):
        if inp.get("type") != "datasource":
            continue
        plugin_id = inp.get("pluginId", "")
        ds_name = DS_TYPE_TO_NAME.get(plugin_id, plugin_id.capitalize())
        uid = get_datasource_uid(ds_name)
        if uid:
            inputs.append({
                "name": inp["name"],
                "type": "datasource",
                "pluginId": plugin_id,
                "value": uid,
            })
    return inputs


def fix_hardcoded_datasource(panel, uid_map):
    """
    Replace any remaining ${DS_*} string references in panels that were
    created without __inputs (our custom dashboards already use uid directly).
    """
    ds = panel.get("datasource")
    if isinstance(ds, str) and ds.startswith("${"):
        # e.g. "${DS_PROMETHEUS}" → look up prometheus uid
        for plugin_id, uid in uid_map.items():
            panel["datasource"] = {"type": plugin_id, "uid": uid}
            break
    elif isinstance(ds, dict) and isinstance(ds.get("uid"), str) and ds["uid"].startswith("${"):
        plugin_id = ds.get("type", "prometheus")
        if plugin_id in uid_map:
            ds["uid"] = uid_map[plugin_id]


def import_dashboard(path):
    with open(path) as f:
        dashboard = json.load(f)

    title = dashboard.get("title", path)
    uid = dashboard.get("uid", "")

    # Delete existing dashboard with this UID so we get a clean import
    _delete(f"/api/dashboards/uid/{uid}")

    # Resolve __inputs for community dashboards
    inputs = build_inputs(dashboard)

    # Also build a uid_map for patching any lingering ${DS_*} in panels
    uid_map = {}
    for plugin_id, ds_name in DS_TYPE_TO_NAME.items():
        u = get_datasource_uid(ds_name)
        if u:
            uid_map[plugin_id] = u

    for panel in dashboard.get("panels", []):
        fix_hardcoded_datasource(panel, uid_map)
        for inner in panel.get("panels", []):  # row panels
            fix_hardcoded_datasource(inner, uid_map)

    payload = {
        "dashboard": dashboard,
        "inputs": inputs,
        "overwrite": True,
        "folderId": 0,
    }
    try:
        result = _post("/api/dashboards/import", payload)
        url = result.get("importedUrl", result.get("url", ""))
        print(f"  [OK] {title} → {GRAFANA_URL}{url}")
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  [ERR] {title}: {e.code} {body[:200]}")


def main():
    files = sys.argv[1:]
    if not files:
        files = sorted(glob.glob("grafana-*-dashboard.json"))
    if not files:
        print("No dashboard JSON files found. Pass filenames as arguments or run from the project root.")
        sys.exit(1)

    print(f"Importing {len(files)} dashboard(s) into {GRAFANA_URL} …")
    for f in files:
        import_dashboard(f)


if __name__ == "__main__":
    main()
