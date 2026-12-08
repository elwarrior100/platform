"""The modbus executive dashboard in Superset (modbus ADR-026, C1: dashboards as code), from a readable definition.

    python3 scripts/modbus-superset-dashboard.py            # build in the LOCAL Superset, then export to git

What it does, against the Superset of the local cluster (http://superset.localhost, admin login from the Secret
superset/superset, never printed):
1. creates (or replaces) the database connection "Gold (serving)" as superset_reader, the two datasets with their
   metrics, the charts and the dashboard, all defined below;
2. exports them (Superset's own asset export) into platform/k8s/superset/assets/modbus/, which is what the import
   Job loads in every cluster (the export masks the database password; the Job passes it from the vault).
Change the definition here, run it, review the YAML diff, commit both.

The metrics are the ADR-026 §1.1 formulas: a ratio over several days or shifts is the ratio of the SUMS (never the
average of ratios), and the datasets join gold.dim_asset by (release, asset_id) (by asset_id alone every sum would be
multiplied by the number of releases).
"""
import base64
import io
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid as uuidlib
import zipfile
from http.cookiejar import CookieJar
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "platform/k8s/superset/assets/modbus"
BASE = os.environ.get("SUPERSET_URL", "http://superset.localhost")
DATABASE = "Gold (serving)"
READER_URI = "postgresql+psycopg2://superset_reader:{pw}@postgres.data.svc.cluster.local:5432/serving"

# ---- the semantic layer: datasets and their metrics (ADR-026 §1.1) -----------------------------------------------
_PUMP_OK = "energy_s > 0 AND volume_m3 > 0"
METRICS = {
    "disponibilidade": ("Disponibilidade", "SUM(run_planned_s)::float / NULLIF(SUM(planned_with_data_s), 0)",
                        "tempo a funcionar ÷ tempo planeado COM dados (sem paragens planeadas nem segundos sem dados)", ",.1%"),
    "cobertura": ("Cobertura", "1 - SUM(no_data_s)::float / NULLIF(SUM(hours * 3600), 0)",
                  "parte do tempo com dados; abaixo de 100 % os outros números valem menos", ",.1%"),
    "avarias": ("Avarias", "SUM(failures)", "número de avarias", ",d"),
    "mtbf_h": ("MTBF (h)", "SUM(run_s) / 3600.0 / NULLIF(SUM(failures), 0)", "horas a funcionar por avaria; vazio sem avarias", ",.1f"),
    "mttr_h": ("MTTR (h)", "SUM(fault_s) / 3600.0 / NULLIF(SUM(failures), 0)", "horas de reparação por avaria; vazio sem avarias", ",.2f"),
    "alarmes_24h": ("Alarmes / 24 h", "SUM(alarms) * 86400.0 / NULLIF(SUM(CASE WHEN alarms IS NOT NULL THEN run_s END), 0)",
                    "alarmes por 24 h a funcionar (só ativos com alarme)", ",.2f"),
    "energia_kwh": ("Energia (kWh)", "SUM(energy_kwh)", "energia elétrica consumida", ",.0f"),
    "kwh_m3": ("Consumo específico (kWh/m³)",
               f"SUM(CASE WHEN {_PUMP_OK} THEN energy_kwh END) / NULLIF(SUM(CASE WHEN {_PUMP_OK} THEN volume_m3 END), 0)",
               "energia da bomba por m³ bombeado (só linhas com energia e volume)", ",.3f"),
    "cop": ("COP (chiller)", "SUM(CASE WHEN asset_type = 'chiller' THEN useful_kwh END) / "
                             "NULLIF(SUM(CASE WHEN asset_type = 'chiller' THEN useful_basis_kwh END), 0)",
            "frio produzido ÷ energia elétrica do chiller", ",.2f"),
    "rendimento": ("Rendimento (bomba, motor)", "SUM(CASE WHEN asset_type IN ('pump', 'motor') THEN useful_kwh END) / "
                   "NULLIF(SUM(CASE WHEN asset_type IN ('pump', 'motor') THEN useful_basis_kwh END), 0)",
                   "energia útil ÷ energia elétrica", ",.1%"),
    "dias_incompletos": ("Dias/turnos incompletos", "SUM(CASE WHEN complete THEN 0 ELSE 1 END)",
                         "linhas com horas em falta (os números desse período estão incompletos)", ",d"),
}
DATASETS = {
    "kpi_turno": ("KPIs por ativo e turno", "kpi_asset_shift"),
    "kpi_dia": ("KPIs por ativo e dia", "kpi_asset_day"),
}


# ---- the ML predictions (modbus ADR-027 step 8): one row per asset, closed hour and task, written every hour ---------
ML_DATASET = "Previsões do ML (por hora)"
# T2 predicts the NEXT hour: the measured value is the `current` of the T2 row of the next hour (a self-join)
ML_SQL = """SELECT p.asset_id, p.hour_utc, p.task, p.score, p.threshold, p.alarm, p.signal, p.predicted,
       n.current AS measured_next, p.model_version, p.provisional
FROM ml.predictions p
LEFT JOIN ml.predictions n ON n.task = p.task AND n.asset_id = p.asset_id AND n.hour_utc = p.hour_utc + interval '1 hour'"""
ML_METRICS = {
    "risco": ("Risco de avaria (6 h)", "MAX(CASE WHEN task = 'T1' THEN score END)",
              "probabilidade de uma avaria por desgaste nas próximas 6 h (modelo T1)", ",.0%"),
    "limiar": ("Limiar de alarme", "MAX(CASE WHEN task = 'T1' THEN threshold END)",
               "acima disto o modelo dá alarme (escolhido para ≤ 1 alarme falso por semana)", ",.0%"),
    "alarmes_ml": ("Alarmes do ML", "SUM(CASE WHEN task = 'T1' AND alarm THEN 1 ELSE 0 END)",
                   "horas com risco acima do limiar", ",d"),
    "temp_prevista": ("Temperatura prevista (°C)", "AVG(CASE WHEN task = 'T2' THEN predicted END)",
                      "a temperatura que o modelo T2 previu para esta hora + 1", ",.1f"),
    "temp_medida": ("Temperatura medida (°C)", "AVG(CASE WHEN task = 'T2' THEN measured_next END)",
                    "a temperatura que depois se mediu nessa hora", ",.1f"),
}


def dataset_sql(view: str) -> str:
    return (f"SELECT k.*, a.asset_type\nFROM gold.{view} k\n"
            f"JOIN gold.dim_asset a ON a.release = k.release AND a.asset_id = k.asset_id")


# ---- a small client for the Superset API (session cookie + CSRF, as the UI does) ----------------------------------
class Superset:
    def __init__(self, base: str, password: str):
        self.base = base
        self.op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(CookieJar()))
        self.h = {"Content-Type": "application/json", "Referer": base}
        tok = self.call("POST", "/api/v1/security/login", {"username": "admin", "password": password, "provider": "db"})
        self.h["Authorization"] = "Bearer " + tok["access_token"]
        self.h["X-CSRFToken"] = self.call("GET", "/api/v1/security/csrf_token/")["result"]

    def call(self, method, path, body=None, raw=False):
        # Content-Type only with a body: Flask answers 400 to a GET that announces JSON and sends none
        headers = self.h if body is not None else {k: v for k, v in self.h.items() if k != "Content-Type"}
        req = urllib.request.Request(self.base + path, method=method, headers=headers,
                                     data=None if body is None else json.dumps(body).encode())
        try:
            with self.op.open(req, timeout=120) as r:
                data = r.read()
        except urllib.error.HTTPError as e:
            raise SystemExit(f"{method} {path}: {e.code} {e.read()[:500]!r}")
        return data if raw else (json.loads(data) if data else {})

    def find(self, kind, col, value):
        q = urllib.parse.quote(json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]}))
        res = self.call("GET", f"/api/v1/{kind}/?q={q}")["result"]
        return res[0]["id"] if res else None


def secret(key: str) -> str:
    raw = subprocess.run(["kubectl", "-n", "superset", "get", "secret", "superset", "-o", f"jsonpath={{.data.{key}}}"],
                         check=True, capture_output=True, text=True).stdout
    return base64.b64decode(raw).decode()


def build(s: Superset) -> int:
    for kind, col, name in (("dashboard", "dashboard_title", "Fábrica — KPIs executivos"),):
        old = s.find(kind, col, name)
        if old:                                   # rebuilt from scratch: the export is the source of truth
            s.call("DELETE", f"/api/v1/{kind}/{old}")
    db = s.find("database", "database_name", DATABASE)
    body = {"database_name": DATABASE, "expose_in_sqllab": False, "allow_run_async": False,
            "sqlalchemy_uri": READER_URI.format(pw=urllib.parse.quote(secret("READER_PASSWORD"), safe=""))}
    db = s.call("PUT", f"/api/v1/database/{db}", body)["id"] if db else s.call("POST", "/api/v1/database/", body)["id"]

    ds_ids = {}
    for key, (label, view) in DATASETS.items():
        old = s.find("dataset", "table_name", label)
        if old:
            for c in s.call("GET", f"/api/v1/dataset/{old}/related_objects")["charts"]["result"]:
                s.call("DELETE", f"/api/v1/chart/{c['id']}")
            s.call("DELETE", f"/api/v1/dataset/{old}")
        ds = s.call("POST", "/api/v1/dataset/", {"database": db, "schema": "gold", "table_name": label,
                                                 "sql": dataset_sql(view)})["id"]
        s.call("PUT", f"/api/v1/dataset/{ds}/refresh")
        cur = s.call("GET", f"/api/v1/dataset/{ds}")["result"]
        cols = [{k: c[k] for k in ("id", "column_name") } | {"is_dttm": c["column_name"] == "production_date"}
                for c in cur["columns"]]
        metrics = [{"metric_name": m, "verbose_name": v, "expression": e, "description": d, "d3format": f}
                   for m, (v, e, d, f) in METRICS.items()]
        s.call("PUT", f"/api/v1/dataset/{ds}?override_columns=true",
               {"main_dttm_col": "production_date", "description": f"gold.{view} com o tipo de ativo (ADR-026 §1.1)",
                "columns": cols, "metrics": metrics})
        ds_ids[key] = ds
    old = s.find("dataset", "table_name", ML_DATASET)
    if old:
        for c in s.call("GET", f"/api/v1/dataset/{old}/related_objects")["charts"]["result"]:
            s.call("DELETE", f"/api/v1/chart/{c['id']}")
        s.call("DELETE", f"/api/v1/dataset/{old}")
    ds = s.call("POST", "/api/v1/dataset/", {"database": db, "schema": "ml", "table_name": ML_DATASET, "sql": ML_SQL})["id"]
    s.call("PUT", f"/api/v1/dataset/{ds}/refresh")
    cur = s.call("GET", f"/api/v1/dataset/{ds}")["result"]
    cols = [{k: c[k] for k in ("id", "column_name")} | {"is_dttm": c["column_name"] == "hour_utc"} for c in cur["columns"]]
    metrics = [{"metric_name": m, "verbose_name": v, "expression": e, "description": d, "d3format": f}
               for m, (v, e, d, f) in ML_METRICS.items()]
    s.call("PUT", f"/api/v1/dataset/{ds}?override_columns=true",
           {"main_dttm_col": "hour_utc", "description": "ml.predictions: T1 risco de avaria (6 h) e T2 temperatura "
                                                       "da hora seguinte (modbus ADR-027 passo 8)",
            "columns": cols, "metrics": metrics})
    ds_ids["ml"] = ds
    return ds_ids


def query_context(ds: int, viz: str, form: dict) -> dict:
    """What the UI saves with a chart (the query it runs), so /api/v1/chart/<id>/data, CSV export and the check script
    work for charts made here, as for charts saved in the UI."""
    filters = [{"col": f["subject"], "op": f["operator"], "val": f["comparator"]} for f in form.get("adhoc_filters", [])]
    if viz == "big_number_total":
        q = {"metrics": [form["metric"]], "columns": []}
    elif viz == "table":
        q = {"metrics": form["metrics"], "columns": form["groupby"], "orderby": [], "row_limit": form["row_limit"]}
    else:                                       # bars per day and asset
        q = {"metrics": form["metrics"], "row_limit": form["row_limit"],
             "columns": [{"timeGrain": form.get("time_grain_sqla", "P1D"), "columnType": "BASE_AXIS", "sqlExpression": form["x_axis"],
                          "label": form["x_axis"], "expressionType": "SQL"}] + form["groupby"]}
    q.update({"filters": filters, "time_range": "No filter", "extras": {"having": "", "where": ""}})
    return {"datasource": {"id": ds, "type": "table"}, "force": False, "queries": [q], "form_data": form,
            "result_format": "json", "result_type": "full"}


def chart(s, dash, name, ds, viz, params):
    form = {"datasource": f"{ds}__table", "viz_type": viz, "time_range": "No filter", **params}
    return s.call("POST", "/api/v1/chart/", {"slice_name": name, "viz_type": viz, "datasource_id": ds,
                                             "datasource_type": "table", "dashboards": [dash],
                                             "params": json.dumps(form),
                                             "query_context": json.dumps(query_context(ds, viz, form))})["id"]


def charts_and_dashboard(s, ds):
    day, shift = ds["kpi_dia"], ds["kpi_turno"]
    # the dashboard first: a chart belongs to it only if created with its id (the layout alone does not link them)
    dash = s.call("POST", "/api/v1/dashboard/", {"dashboard_title": "Fábrica — KPIs executivos", "slug": "kpis",
                                                 "published": True})["id"]
    chart_ = lambda *a: chart(s, dash, *a)
    big = lambda m, sub, extra=None: {"metric": m, "subheader": sub, "header_font_size": 0.4,
                                      "adhoc_filters": extra or []}
    pump = [{"clause": "WHERE", "expressionType": "SIMPLE", "subject": "asset_type", "operator": "==", "comparator": "pump"}]
    c = {
        "disp": chart_("Disponibilidade", day, "big_number_total", big("disponibilidade", "todos os ativos, período escolhido")),
        "kwh": chart_("Consumo específico da bomba", day, "big_number_total", big("kwh_m3", "kWh por m³ bombeado", pump)),
        "cop": chart_("COP do chiller", day, "big_number_total", big("cop", "frio ÷ eletricidade")),
        "cob": chart_("Cobertura dos dados", day, "big_number_total", big("cobertura", "abaixo de 100 %: números incompletos")),
        "turno": chart_("Por ativo e turno", shift, "table", {
            "query_mode": "aggregate", "groupby": ["asset_id", "shift"],
            "metrics": ["disponibilidade", "avarias", "mtbf_h", "mttr_h", "energia_kwh", "kwh_m3", "cop", "rendimento",
                        "alarmes_24h", "cobertura", "dias_incompletos"],
            "order_desc": False, "row_limit": 100, "table_timestamp_format": "%Y-%m-%d"}),
        "dia": chart_("Disponibilidade por dia", day, "echarts_timeseries_bar", {
            "x_axis": "production_date", "time_grain_sqla": "P1D", "metrics": ["disponibilidade"], "groupby": ["asset_id"],
            "y_axis_format": ",.0%", "row_limit": 1000}),
        "energia": chart_("Energia por dia e ativo", day, "echarts_timeseries_bar", {
            "x_axis": "production_date", "time_grain_sqla": "P1D", "metrics": ["energia_kwh"], "groupby": ["asset_id"],
            "stack": "Stack", "row_limit": 1000}),
    }
    ml = ds["ml"]
    t1 = [{"clause": "WHERE", "expressionType": "SIMPLE", "subject": "task", "operator": "==", "comparator": "T1"}]
    t2 = [{"clause": "WHERE", "expressionType": "SIMPLE", "subject": "task", "operator": "==", "comparator": "T2"}]
    c.update({
        "risco": chart_("Risco de avaria nas próximas 6 h", ml, "echarts_timeseries_line", {
            "x_axis": "hour_utc", "time_grain_sqla": "PT1H", "metrics": ["risco"], "groupby": ["asset_id"],
            "adhoc_filters": t1, "y_axis_format": ",.0%", "row_limit": 5000}),
        "alarmes": chart_("Alarmes do ML", ml, "big_number_total", big("alarmes_ml", "horas com risco acima do limiar", t1)),
        "temp": chart_("Temperatura da hora seguinte: prevista e medida", ml, "echarts_timeseries_line", {
            "x_axis": "hour_utc", "time_grain_sqla": "PT1H", "metrics": ["temp_prevista", "temp_medida"],
            "groupby": ["asset_id"], "adhoc_filters": t2, "row_limit": 5000}),
    })
    rows = [["disp", "kwh", "cop", "cob"], ["turno"], ["dia", "energia"], ["nota_ml"], ["risco", "alarmes"], ["temp"]]
    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for i, row in enumerate(rows):
        rid = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for key in row:
            if key == "nota_ml":                     # a note, not a chart: what these predictions are worth today
                pos[rid]["children"].append("MARKDOWN-nota_ml")
                pos["MARKDOWN-nota_ml"] = {"type": "MARKDOWN", "id": "MARKDOWN-nota_ml", "children": [],
                                           "parents": ["ROOT_ID", "GRID_ID", rid],
                                           "meta": {"width": 12, "height": 18, "code": ML_NOTE}}
                continue
            cid = f"CHART-{key}"
            pos[rid]["children"].append(cid)
            pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"chartId": c[key], "width": (8 if key == "risco" else 4) if row == ["risco", "alarmes"]
                                 else 12 // len(row), "height": 50 if key != "turno" else 70}}
    sel = lambda fid, name, col, dsid: {
        "id": fid, "name": name, "filterType": "filter_select", "type": "NATIVE_FILTER", "description": "",
        "targets": [{"datasetId": dsid, "column": {"name": col}}], "controlValues": {"multiSelect": True,
        "enableEmptyFilter": False, "searchAllOptions": False, "inverseSelection": False},
        "defaultDataMask": {"filterState": {}, "extraFormData": {}, "ownState": {}}, "cascadeParentIds": [],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": []}}
    filters = [
        {"id": "NATIVE_FILTER-periodo", "name": "Período", "filterType": "filter_time", "type": "NATIVE_FILTER",
         "description": "dias de produção", "targets": [{}], "controlValues": {"enableEmptyFilter": False},
         "defaultDataMask": {"filterState": {}, "extraFormData": {}, "ownState": {}}, "cascadeParentIds": [],
         "scope": {"rootPath": ["ROOT_ID"], "excluded": []}},
        sel("NATIVE_FILTER-ativo", "Ativo", "asset_id", day),
        sel("NATIVE_FILTER-turno", "Turno", "shift", shift),
    ]
    meta = {"native_filter_configuration": filters, "color_scheme": "supersetColors", "refresh_frequency": 0,
            "cross_filters_enabled": True}
    s.call("PUT", f"/api/v1/dashboard/{dash}", {"position_json": json.dumps(pos), "json_metadata": json.dumps(meta)})
    return dash


ML_NOTE = """### Previsões do ML (em validação)
**Risco de avaria nas próximas 6 h** (modelo T1) e **temperatura da hora seguinte** (modelo T2), calculados de hora a
hora (modbus ADR-027). Passaram no histórico de validação, mas **até o simulador ao vivo ter carga variável e avarias
agendadas (passo 9) o risco fica perto de 0 e não quer dizer nada**: o modelo aprendeu um mundo que o ao vivo ainda
não tem. Antes de confiar nestes números, ver a validação ao vivo (passo 10)."""


def write_kustomization() -> None:
    """platform/k8s/superset/kustomization.yaml: the manifests plus the ConfigMap superset-assets with every exported
    file (a ConfigMap key cannot hold "/", so "datasets/x/y.yaml" becomes "datasets__x__y.yaml"; the Job maps it back)."""
    files = sorted(OUT.rglob("*.yaml"))
    lines = ["# Generated by scripts/modbus-superset-dashboard.py: the Superset manifests and the exported dashboard assets.",
             "apiVersion: kustomize.config.k8s.io/v1beta1", "kind: Kustomization", "namespace: superset",
             "resources:", "  - superset.yaml", "  - import-job.yaml", "configMapGenerator:", "  - name: superset-assets",
             "    files:"]
    for f in files:
        rel = f.relative_to(OUT)
        lines.append(f"      - {'__'.join(rel.parts)}={f.relative_to(OUT.parent.parent)}")
    (OUT.parent.parent / "kustomization.yaml").write_text("\n".join(lines) + "\n")


def pin_chart_uuids(text: str) -> str:
    """Fixes the layout of an exported dashboard YAML so it imports right in ANOTHER Superset.

    The layout built above points at each chart only by its numeric id in this Superset (meta.chartId), which means
    nothing elsewhere. The export, not finding a uuid in those boxes, appends every chart once more in an extra row
    (ROW-N-<random>), this time with meta.uuid; the importer re-points only boxes with a uuid, so in another cluster
    the real boxes show "There is no chart definition" and the charts sit in that extra row at the end. Here: learn
    chartId -> uuid from the extra row, delete it, and put the uuid in the real boxes."""
    lines = text.split("\n")
    start = lines.index("position:") + 1
    end = next(k for k in range(start, len(lines)) if lines[k] and not lines[k].startswith(" "))
    blocks, key = {}, None                                 # top-level keys of position: "  KEY:" -> its lines
    for ln in lines[start:end]:
        if m := re.match(r"^  ([^\s:]+):", ln):
            key = m.group(1)
            blocks[key] = []
        blocks[key].append(ln)
    extra = [k for k in blocks if k.startswith("ROW-N-")]
    drop = set(extra)
    chart_uuid = {}
    for row in extra:
        for child in re.findall(r"^    - (CHART-\S+)$", "\n".join(blocks[row]), re.M):
            body = "\n".join(blocks[child])
            chart_uuid[re.search(r"chartId: (\d+)", body).group(1)] = re.search(r"uuid: (\S+)", body).group(1)
            drop.add(child)
    out = []
    for k, b in blocks.items():
        if k in drop:
            continue
        for ln in b:
            if re.match(r"^    - ROW-N-\S+$", ln):
                continue
            out.append(ln)
            m = re.match(r"^(\s+)chartId: (\d+)$", ln)
            if m and not any("uuid:" in x for x in b):
                if m.group(2) not in chart_uuid:
                    raise SystemExit(f"layout box {k}: no uuid known for chartId {m.group(2)}")
                out.append(f"{m.group(1)}uuid: {chart_uuid[m.group(2)]}")
    return "\n".join(lines[:start] + out + lines[end:])


def export(s, dashboard_id: int) -> None:
    q = urllib.parse.quote(f"!({dashboard_id})")
    data = s.call("GET", f"/api/v1/dashboard/export/?q={q}", raw=True)
    if OUT.exists():
        shutil.rmtree(OUT)
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for name in z.namelist():
            rel = Path(*Path(name).parts[1:])                    # drop the "dashboard_export_<time>/" folder
            (OUT / rel).parent.mkdir(parents=True, exist_ok=True)
            (OUT / rel).write_bytes(z.read(name))
    # stable files and identities: no ids in file names, and every uuid derived from the object's kind and name, so a
    # rebuild produces the same uuids and the import (which matches by uuid) updates the objects instead of adding new
    ns = uuidlib.UUID("6f3c1d2e-8a4b-4c5d-9e6f-0a1b2c3d4e5f")
    mapping = {}
    for f in sorted(OUT.rglob("*.yaml")):
        text = f.read_text()
        m = re.search(r"^uuid: ([0-9a-f-]{36})$", text, re.M)
        title = re.search(r"^(?:database_name|table_name|slice_name|dashboard_title): (.+)$", text, re.M)
        if m and title:
            mapping[m.group(1)] = str(uuidlib.uuid5(ns, f"{f.parent.parts[len(OUT.parts)]}:{title.group(1).strip()}"))
    for f in list(OUT.rglob("*.yaml")):
        text = f.read_text()
        for old_id, new_id in mapping.items():
            text = text.replace(old_id, new_id)
        f.unlink()
        (f.parent / re.sub(r"_\d+\.yaml$", ".yaml", f.name)).write_text(text)
    for f in (OUT / "dashboards").glob("*.yaml"):               # charts by uuid in the layout (see pin_chart_uuids)
        f.write_text(pin_chart_uuids(f.read_text()))
    # the dashboard export says "type: Dashboard"; the asset importer the Job uses (it overwrites everything and takes
    # the passwords apart) only accepts "type: assets". The timestamp is dropped so an unchanged export is no git diff.
    (OUT / "metadata.yaml").write_text("version: 1.0.0\ntype: assets\n")
    write_kustomization()
    for f in OUT.rglob("*.yaml"):                                # the export masks it; check anyway
        if "superset_reader:" in f.read_text() and "XXXXXXXXXX" not in f.read_text():
            raise SystemExit(f"{f}: the database password is not masked")
    print(f"exported to {OUT.relative_to(ROOT)}: {sorted(str(p.relative_to(OUT)) for p in OUT.rglob('*.yaml'))}")


if __name__ == "__main__":
    s = Superset(BASE, secret("ADMIN_PASSWORD"))
    ds = build(s)
    dash = charts_and_dashboard(s, ds)
    export(s, dash)
    # what was built here is removed: the import Job puts back exactly what is in git (the same names and uuids)
    for c in s.call("GET", f"/api/v1/dashboard/{dash}/charts")["result"]:
        s.call("DELETE", f"/api/v1/chart/{c['id']}")
    s.call("DELETE", f"/api/v1/dashboard/{dash}")
    for d in ds.values():
        s.call("DELETE", f"/api/v1/dataset/{d}")
    s.call("DELETE", f"/api/v1/database/{s.find('database', 'database_name', DATABASE)}")
    print("built objects removed; the import Job (or: superset-import) loads the exported YAML")
