#!/usr/bin/env python3
"""
Grafana dashboard provisioning helper.

MODES
-----
Default (no flags) — import / re-import all dashboards into a live Grafana:
    python provision_grafana.py

--generate-k8s — download community dashboards from grafana.com and append
    them to k8s/observability-stack/grafana-dashboards.yaml as ConfigMaps so future deploys load
    them automatically (no manual import needed):
    python provision_grafana.py --generate-k8s

Prerequisites for default mode:
    kubectl port-forward svc/grafana 3000:3000 -n observability
"""

import glob
import json
import sys
import textwrap
import time
import urllib.request
import urllib.error
import base64
from pathlib import Path

GRAFANA_URL = "http://localhost:3000"
GRAFANA_USER = "admin"
GRAFANA_PASS = "admin"
GRAFANA_COM = "https://grafana.com/api/dashboards"
PROM_TIME_INTERVAL = "5s"
K8S_DASHBOARDS_YAML = (
    Path(__file__).parent / "k8s" / "observability-stack" / "grafana-dashboards.yaml"
)

# Map plugin type → datasource name in this cluster
DS_NAME = {
    "prometheus": "Prometheus",
    "loki": "Loki",
    "jaeger": "Jaeger",
}

# Community dashboards from grafana.com: (label, grafana_com_id)
#
# NOTE: The authoritative deploy path is now Kustomize — these JSONs live in
# k8s/dashboards/community-{large,small}/ and `kubectl apply -k k8s/` puts
# them into Grafana automatically. This list only matters for the manual
# port-forward import flow below and for `--generate-k8s` regeneration.
COMMUNITY_DASHBOARDS = [
    ("Elasticsearch", 14191),
    ("MinIO", 13502),
    ("NGINX Ingress", 9614),
    ("PostgreSQL / TimescaleDB", 9628),
    # Milvus (19034) was unpublished from grafana.com — import manually
    # if/when a replacement is chosen.
    ("cert-manager", 20842),
    ("Keycloak", 10441),
    ("DCGM (NVIDIA GPU)", 12239),
    ("Kubernetes / Views / Nodes", 15759),
    ("Kubernetes / Views / Pods", 15760),
    ("Kubernetes / Views / Namespaces", 15761),
    ("Node Exporter Full", 1860),
]


# ─── HTTP helpers ─────────────────────────────────────────────────────────────


def _headers():
    creds = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASS}".encode()).decode()
    return {"Authorization": f"Basic {creds}", "Content-Type": "application/json"}


def _get(url, extra=None):
    req = urllib.request.Request(url, headers={**_headers(), **(extra or {})})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read())


def _post(url, payload):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers=_headers(), method="POST")
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read())


def _put(url, payload):
    """Send an HTTP PUT request to Grafana and return parsed JSON."""
    data = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers=_headers(), method="PUT")
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read())


def _delete(path):
    req = urllib.request.Request(
        f"{GRAFANA_URL}{path}", headers=_headers(), method="DELETE"
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())
    except (urllib.error.HTTPError, urllib.error.URLError):
        pass


def ensure_prometheus_interval():
    """Ensure Prometheus datasource has jsonData.timeInterval for $__rate_interval stability."""
    name = DS_NAME["prometheus"]
    try:
        ds = _get(f"{GRAFANA_URL}/api/datasources/name/{urllib.request.quote(name)}")
    except urllib.error.HTTPError:
        print(f"  WARNING: datasource '{name}' not found; skipping interval enforcement")
        return

    json_data = ds.get("jsonData") or {}
    if json_data.get("timeInterval") == PROM_TIME_INTERVAL:
        print(f"  [OK]  datasource '{name}' timeInterval already {PROM_TIME_INTERVAL}")
        return

    json_data["timeInterval"] = PROM_TIME_INTERVAL
    payload = {
        "id": ds["id"],
        "uid": ds["uid"],
        "orgId": ds.get("orgId", 1),
        "name": ds["name"],
        "type": ds["type"],
        "access": ds.get("access", "proxy"),
        "url": ds.get("url", "http://prometheus:9090"),
        "basicAuth": ds.get("basicAuth", False),
        "isDefault": ds.get("isDefault", True),
        "jsonData": json_data,
    }
    try:
        _put(f"{GRAFANA_URL}/api/datasources/uid/{ds['uid']}", payload)
        print(f"  [OK]  datasource '{name}' timeInterval set to {PROM_TIME_INTERVAL}")
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  [ERR] failed to update datasource '{name}': HTTP {e.code} — {body[:250]}")


# ─── Datasource UID resolution ────────────────────────────────────────────────

_uid_cache: dict = {}


def get_ds_uid(plugin_type):
    if plugin_type in _uid_cache:
        return _uid_cache[plugin_type]
    name = DS_NAME.get(plugin_type, plugin_type.capitalize())
    try:
        ds = _get(f"{GRAFANA_URL}/api/datasources/name/{urllib.request.quote(name)}")
        _uid_cache[plugin_type] = ds["uid"]
        return ds["uid"]
    except urllib.error.HTTPError:
        print(f"  WARNING: datasource '{name}' not found")
        return None


def _build_inputs(dashboard):
    inputs = []
    for inp in dashboard.get("__inputs", []):
        if inp.get("type") != "datasource":
            continue
        uid = get_ds_uid(inp.get("pluginId", ""))
        if uid:
            inputs.append(
                {
                    "name": inp["name"],
                    "type": "datasource",
                    "pluginId": inp["pluginId"],
                    "value": uid,
                }
            )
    return inputs


def _patch_ds(panel):
    ds = panel.get("datasource")
    if isinstance(ds, str) and ds.startswith("${"):
        uid = get_ds_uid("prometheus")
        if uid:
            panel["datasource"] = {"type": "prometheus", "uid": uid}
    elif isinstance(ds, dict):
        uid_val = ds.get("uid", "")
        if isinstance(uid_val, str) and uid_val.startswith("${"):
            uid = get_ds_uid(ds.get("type", "prometheus"))
            if uid:
                ds["uid"] = uid
    for tgt in panel.get("targets", []):
        tds = tgt.get("datasource")
        if isinstance(tds, str) and tds.startswith("${"):
            uid = get_ds_uid("prometheus")
            if uid:
                tgt["datasource"] = {"type": "prometheus", "uid": uid}
        elif isinstance(tds, dict):
            uid_val = tds.get("uid", "")
            if isinstance(uid_val, str) and uid_val.startswith("${"):
                uid = get_ds_uid(tds.get("type", "prometheus"))
                if uid:
                    tds["uid"] = uid


def _patch_panels(dashboard):
    for panel in dashboard.get("panels", []):
        _patch_ds(panel)
        for sub in panel.get("panels", []):
            _patch_ds(sub)


# ─── Import into live Grafana ─────────────────────────────────────────────────


def import_dashboard(dashboard, label):
    uid = dashboard.get("uid", "")
    if uid:
        _delete(f"/api/dashboards/uid/{uid}")
    dashboard.pop("id", None)
    inputs = _build_inputs(dashboard)
    _patch_panels(dashboard)
    payload = {
        "dashboard": dashboard,
        "inputs": inputs,
        "overwrite": True,
        "folderId": 0,
    }
    try:
        result = _post(f"{GRAFANA_URL}/api/dashboards/import", payload)
        url = result.get("importedUrl", result.get("url", ""))
        print(f"  [OK]  {label} → {GRAFANA_URL}{url}")
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  [ERR] {label}: HTTP {e.code} — {body[:300]}")
    except Exception as e:
        print(f"  [ERR] {label}: {e}")


def import_file(path):
    with open(path) as f:
        dashboard = json.load(f)
    import_dashboard(dashboard, dashboard.get("title", path))


def import_community_live(label, gcom_id):
    url = f"{GRAFANA_COM}/{gcom_id}/revisions/latest/download"
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=20) as r:
            dashboard = json.load(r)
        import_dashboard(dashboard, label)
    except urllib.error.URLError as e:
        print(f"  [SKIP] {label}: grafana.com download failed ({e.reason})")
    except Exception as e:
        print(f"  [SKIP] {label}: {e}")


def wait_for_grafana():
    print(f"Waiting for Grafana at {GRAFANA_URL} …", end="", flush=True)
    for _ in range(30):
        try:
            _get(f"{GRAFANA_URL}/api/health")
            print(" ready.")
            return True
        except Exception:
            print(".", end="", flush=True)
            time.sleep(2)
    print("\nERROR: Grafana not reachable. Is port-forward running?")
    return False


# ─── --generate-k8s: download + append community dashboards to YAML ──────────


def _configmap_block(name, dashboards_dict):
    """Return a YAML ConfigMap string with each key being a .json file."""
    data_lines = []
    for fname, content in dashboards_dict.items():
        indented = textwrap.indent(json.dumps(content, indent=2), "    ")
        data_lines.append(f"  {fname}: |\n{indented}")
    data_block = "\n".join(data_lines)
    return (
        f"apiVersion: v1\n"
        f"kind: ConfigMap\n"
        f"metadata:\n"
        f"  name: {name}\n"
        f"  namespace: observability\n"
        f"  labels:\n"
        f"    app: grafana\n"
        f"    component: monitoring\n"
        f"data:\n"
        f"{data_block}\n"
    )


def generate_k8s():
    """
    Download community dashboards from grafana.com and append them as
    ConfigMaps to k8s/observability-stack/grafana-dashboards.yaml, split into groups of 4
    to stay well under the 1MB ConfigMap limit.
    """
    print("Downloading community dashboards from grafana.com …")
    downloaded = {}
    for label, gcom_id in COMMUNITY_DASHBOARDS:
        url = f"{GRAFANA_COM}/{gcom_id}/revisions/latest/download"
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=20) as r:
                dashboard = json.load(r)
            safe_name = label.lower().replace(" ", "-").replace("/", "-")
            downloaded[f"{safe_name}.json"] = dashboard
            print(f"  [OK]  {label} ({gcom_id})")
        except Exception as e:
            print(f"  [SKIP] {label}: {e}")
        time.sleep(0.3)

    if not downloaded:
        print("No dashboards downloaded — nothing to write.")
        return

    # Split into groups of 4 to stay under 1MB per ConfigMap
    items = list(downloaded.items())
    groups = [items[i : i + 4] for i in range(0, len(items), 4)]

    # Strip any existing community ConfigMaps from the YAML file
    existing = K8S_DASHBOARDS_YAML.read_text()
    # Remove everything after the last custom-dashboards ConfigMap separator
    marker = "# --- community dashboards (auto-generated) ---"
    if marker in existing:
        existing = existing[: existing.index(marker)]

    new_blocks = [marker]
    for idx, group in enumerate(groups, 1):
        cm_name = f"grafana-community-dashboards-{idx}"
        new_blocks.append(_configmap_block(cm_name, dict(group)))
        print(f"  → ConfigMap: {cm_name} ({len(group)} dashboards)")

    # Also add volume mounts note (just comment, user adds to grafana.yaml manually
    # or we update the deployment)
    updated = existing.rstrip() + "\n---\n" + "\n---\n".join(new_blocks) + "\n"
    K8S_DASHBOARDS_YAML.write_text(updated)

    # Print the volume names so the user knows what to mount
    print(f"\nUpdated: {K8S_DASHBOARDS_YAML}")
    print(
        "\nAdd these to the Grafana Deployment volumeMounts + volumes in grafana.yaml:"
    )
    for idx in range(1, len(groups) + 1):
        print(f"  volume name: grafana-community-dashboards-{idx}")
        print(f"  configMap:   grafana-community-dashboards-{idx}")
        print(f"  mountPath:   /var/lib/grafana/dashboards/community-{idx}")
    print(
        "\nThen run: kubectl apply -k k8s/ && kubectl rollout restart deployment/grafana -n observability"
    )


# ─── Main ─────────────────────────────────────────────────────────────────────


def main():
    if "--generate-k8s" in sys.argv:
        generate_k8s()
        return

    if not wait_for_grafana():
        sys.exit(1)

    print("\n── Datasource checks ─────────────────────────────────────────")
    ensure_prometheus_interval()

    for plugin in ("prometheus", "loki", "jaeger"):
        get_ds_uid(plugin)

    print("\n── Custom dashboards ──────────────────────────────────────────")
    for f in sorted(glob.glob("grafana-*-dashboard.json")):
        import_file(f)

    print("\n── Community dashboards (from grafana.com) ────────────────────")
    for label, gcom_id in COMMUNITY_DASHBOARDS:
        import_community_live(label, gcom_id)
        time.sleep(0.3)

    print("\nDone. Refresh your Grafana browser tab.")


if __name__ == "__main__":
    main()
