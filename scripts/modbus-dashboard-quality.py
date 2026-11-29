"""Generates projects/modbus/k8s/ingest/dashboard-quality.yaml (modbus ADR-023). The SQL lives here, readable;
run it after a change and commit both:  python3 scripts/modbus-dashboard-quality.py
"""
import json
import sys

LIVE = {"type": "grafana-postgresql-datasource", "uid": "live-timescale"}
SERV = {"type": "grafana-postgresql-datasource", "uid": "serving-pg"}


def th(*steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in steps]}


def stat(title, ds, sql, x, y, w=4, h=4, unit=None, steps=None, mappings=None, desc=None, decimals=None):
    d = {"thresholds": steps or th((None, "green"))}
    if unit:
        d["unit"] = unit
    if mappings:
        d["mappings"] = mappings
    if decimals is not None:
        d["decimals"] = decimals
    p = {"type": "stat", "title": title, "datasource": ds, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "fieldConfig": {"defaults": d, "overrides": []},
         "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                     "colorMode": "background", "graphMode": "none", "textMode": "value_and_name" if False else "auto"},
         "targets": [{"refId": "A", "datasource": ds, "format": "table", "rawQuery": True, "editorMode": "code",
                      "rawSql": sql}]}
    if desc:
        p["description"] = desc
    return p


def table(title, ds, sql, x, y, w, h, overrides=None, desc=None, defaults=None):
    p = {"type": "table", "title": title, "datasource": ds, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "fieldConfig": {"defaults": defaults or {}, "overrides": overrides or []},
         "options": {"showHeader": True, "cellHeight": "sm"},
         "targets": [{"refId": "A", "datasource": ds, "format": "table", "rawQuery": True, "editorMode": "code",
                      "rawSql": sql}]}
    if desc:
        p["description"] = desc
    return p


def series(title, ds, sql, x, y, w, h, unit=None, bars=False, desc=None, minv=None, maxv=None):
    custom = {"drawStyle": "bars" if bars else "line", "fillOpacity": 60 if bars else 10, "showPoints": "auto",
              "stacking": {"mode": "normal" if bars else "none"}}
    d = {"custom": custom}
    if unit:
        d["unit"] = unit
    if minv is not None:
        d["min"] = minv
    if maxv is not None:
        d["max"] = maxv
    p = {"type": "timeseries", "title": title, "datasource": ds, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "fieldConfig": {"defaults": d, "overrides": []},
         "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
         "targets": [{"refId": "A", "datasource": ds, "format": "time_series", "rawQuery": True, "editorMode": "code",
                      "rawSql": sql}]}
    if desc:
        p["description"] = desc
    return p


def row(title, y):
    return {"type": "row", "title": title, "collapsed": False, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}


STATUS_MAP = [{"type": "value", "options": {
    "pass": {"text": "pass", "color": "green"}, "warn": {"text": "warn", "color": "yellow"},
    "fail": {"text": "fail", "color": "red"}}}]

# a grelha do G2: cada dia × as 24 horas ESPERADAS (generate_series), mesmo as que não têm linha (= sem silver)
hours = ",\n       ".join(
    f"max(CASE WHEN h = {i} THEN code END) AS \"{i:02d}\"" for i in range(24))
G2_GRID = f"""WITH days AS (
  SELECT d::date AS day FROM generate_series(date_trunc('day', $__timeFrom()::timestamptz),
                                             date_trunc('day', $__timeTo()::timestamptz), interval '1 day') d),
grid AS (
  SELECT days.day, h, CASE WHEN r.status IS NULL THEN CASE WHEN days.day + h * interval '1 hour' < now() - interval '1 hour'
                                                         THEN 'falta' END
                           WHEN NOT r.merged THEN r.status || ' (branch)' ELSE r.status END AS code
    FROM days CROSS JOIN generate_series(0, 23) h
    LEFT JOIN quality.gate_runs r ON r.gate = 'G2' AND r.partition_start = days.day + h * interval '1 hour')
SELECT day::text AS "dia (UTC)",
       {hours}
  FROM grid GROUP BY day ORDER BY day DESC"""

GRID_MAP = [{"type": "value", "options": {
    "pass": {"text": "✓", "color": "green", "index": 0}, "warn": {"text": "!", "color": "yellow", "index": 1},
    "fail": {"text": "✗", "color": "red", "index": 2}, "fail (branch)": {"text": "✗", "color": "red", "index": 3},
    "warn (branch)": {"text": "!", "color": "orange", "index": 4},
    "falta": {"text": "·", "color": "#8e8e8e", "index": 5}}}]

panels = []
y = 0
panels.append(row("Os gates estão a passar?", y)); y += 1
panels += [
    stat("G1: lotes recusados (24 h)", LIVE,
         "SELECT count(*) FILTER (WHERE status = 'fail') AS recusados FROM live.g1_batches "
         "WHERE validated_at > now() - interval '24 hours'", 0, y, steps=th((None, "green"), (1, "red")),
         desc="Lotes do bronze recusados pelo G1 nas últimas 24 h (live.g1_batches, copiado por um trigger na spool)."),
    stat("G1: lotes aceites (24 h)", LIVE,
         "SELECT count(*) FILTER (WHERE status = 'pass') AS aceites FROM live.g1_batches "
         "WHERE validated_at > now() - interval '24 hours'", 4, y, steps=th((None, "red"), (1, "green"))),
    stat("G2: horas com fail / warn (24 h)", SERV,
         "SELECT count(*) FILTER (WHERE status = 'fail') AS fail, count(*) FILTER (WHERE status = 'warn') AS warn "
         "FROM quality.gate_runs WHERE gate = 'G2' AND partition_start > now() - interval '24 hours'", 8, y,
         steps=th((None, "green"), (1, "orange"))),
    stat("G3: último dia", SERV,
         "SELECT partition AS dia, status FROM quality.gate_runs WHERE gate = 'G3' ORDER BY partition_start DESC LIMIT 1",
         12, y, mappings=STATUS_MAP),
    stat("LATEST_STABLE", SERV, "SELECT release FROM gold.release_status", 16, y, w=5,
         desc="A release que o BI mostra (gold.release_status)."),
    stat("Idade da release estável", SERV,
         "SELECT extract(epoch FROM now() - set_at) AS idade FROM gold.release_status", 21, y, w=3, unit="s",
         steps=th((None, "green"), (30 * 3600, "orange"), (54 * 3600, "red")),
         desc="Há quanto tempo o LATEST_STABLE se mexeu. Sai uma release por dia (02:40 UTC): mais de 30 h é um aviso."),
]
y += 4
panels.append(table("G2 por hora (✓ pass · ! warn · ✗ fail · · sem silver)", SERV, G2_GRID, 0, y, 24, 9,
                    defaults={"mappings": GRID_MAP, "custom": {"align": "center",
                                                               "cellOptions": {"type": "color-background"}}},
                    overrides=[{"matcher": {"id": "byName", "options": "dia (UTC)"},
                                "properties": [{"id": "custom.cellOptions", "value": {"type": "auto"}},
                                               {"id": "custom.width", "value": 110}]}],
                    desc="Cada dia do intervalo × as 24 horas esperadas. '·' = a hora não tem silver no main (o G2 "
                         "recusou-a, ou não correu). '(branch)' = a última avaliação falhou e ficou num branch."))
y += 9
panels.append(table("Regras que avisaram ou bloquearam", SERV,
                    """SELECT r.partition_start AS "partição", f.gate, f.rule AS regra, f.severity AS severidade,
       nullif(f.asset, '') AS ativo, f.detail AS detalhe, CASE WHEN r.merged THEN 'main' ELSE r.ref END AS onde
  FROM quality.gate_findings f JOIN quality.gate_runs r USING (gate, partition)
 WHERE $__timeFilter(r.partition_start)
 ORDER BY r.partition_start DESC, f.gate, f.n LIMIT 300""", 0, y, 24, 8,
                    overrides=[{"matcher": {"id": "byName", "options": "severidade"},
                                "properties": [{"id": "mappings", "value": [{"type": "value", "options": {
                                    "warn": {"color": "yellow"}, "blocker": {"color": "red"}}}]},
                                               {"id": "custom.cellOptions", "value": {"type": "color-text"}}]}]))
y += 8
panels.append(row("Os dados estão completos?", y)); y += 1
panels += [
    series("Cobertura por ativo e dia (gold da release estável)", SERV,
           "SELECT start_utc AS time, asset_id AS metric, coverage * 100 AS cobertura FROM gold.kpi_asset_day "
           "WHERE $__timeFilter(start_utc) ORDER BY 1", 0, y, 12, 8, unit="percent", minv=0, maxv=100,
           desc="Percentagem das horas do dia com dados (kpi_asset_day.coverage)."),
    series("Leituras GOOD por ativo e dia", SERV,
           "SELECT date_trunc('day', hour_utc) AS time, asset_id AS metric, "
           "100.0 * sum(good_samples) / nullif(sum(samples), 0) AS good FROM gold.fact_tag_hour "
           "WHERE $__timeFilter(hour_utc) GROUP BY 1, 2 ORDER BY 1", 12, y, 12, 8, unit="percent", maxv=100),
]
y += 8
panels.append(table("Sinais analógicos com menos dados (no intervalo)", SERV,
                    """SELECT f.asset_id AS ativo, f.tag_name AS sinal, sum(f.samples) AS amostras,
       round(100.0 * sum(f.good_samples) / nullif(sum(f.samples), 0), 2) AS "% GOOD",
       round(100.0 * sum(f.minutes_with_data) / (60.0 * count(*)), 2) AS "% minutos com dados"
  FROM gold.fact_tag_hour f
  JOIN gold.dim_tag d ON d.release = f.release AND d.asset_id = f.asset_id AND d.tag_name = f.tag_name
 WHERE d.kind = 'analog' AND $__timeFilter(f.hour_utc)
 GROUP BY 1, 2 ORDER BY 5, 4 LIMIT 15""", 0, y, 24, 7,
                    desc="Só os sinais analógicos: os de evento (estado, alarme, Connected) só mudam de vez em quando "
                         "e teriam sempre poucos minutos com dados."))
y += 7
panels.append(row("Os dados estão frescos? O live está são?", y)); y += 1
panels += [
    stat("Atraso do live", LIVE,
         "SELECT extract(epoch FROM now() - max(ingest_time)) AS atraso FROM live.readings "
         "WHERE time > now() - interval '1 hour'", 0, y, unit="s", decimals=1,
         steps=th((None, "green"), (5, "orange"), (60, "red"))),
    stat("Última hora de silver no main", SERV,
         "SELECT extract(epoch FROM now() - (max(partition_start) + interval '1 hour')) AS idade "
         "FROM quality.gate_runs WHERE gate = 'G2' AND merged", 4, y, unit="s",
         steps=th((None, "green"), (2.5 * 3600, "orange"), (6 * 3600, "red")),
         desc="Há quanto tempo acabou a hora mais recente com silver no main. A silver corre aos :25: ~1,5 h é o normal."),
    stat("Falhas do trigger (desde a instalação)", LIVE, "SELECT failures AS falhas FROM live.health", 8, y,
         steps=th((None, "green"), (1, "orange"))),
    stat("Relógio desalinhado (última hora)", LIVE,
         "SELECT 100.0 * count(*) FILTER (WHERE clock_skew) / nullif(count(*), 0) AS skew FROM live.readings "
         "WHERE time > now() - interval '1 hour'", 12, y, unit="percent", decimals=2,
         steps=th((None, "green"), (0.01, "orange"))),
    table("Latência medida (DoD 1: < 5 s no ecrã)", SERV,
          """SELECT measured_at AS medido, env AS cluster, via, runs AS corridas, round(median_s::numeric, 2) AS mediana,
       round(p95_s::numeric, 2) AS p95, round(screen_p95_s::numeric, 2) AS "p95 no ecrã"
  FROM quality.latency_runs ORDER BY measured_at DESC LIMIT 10""", 16, y, 8, 4),
]
y += 4
panels.append(series("G1: lotes por hora", LIVE,
                     "SELECT time_bucket('1 hour', validated_at) AS time, status AS metric, count(*) AS lotes "
                     "FROM live.g1_batches WHERE $__timeFilter(validated_at) GROUP BY 1, 2 ORDER BY 1",
                     0, y, 24, 6, bars=True))

dash = {"uid": "modbus-quality", "title": "Modbus · Qualidade", "tags": ["modbus", "quality"], "timezone": "utc",
        "refresh": "5m", "time": {"from": "now-7d", "to": "now"}, "schemaVersion": 39, "editable": False,
        "description": "Gates G1/G2/G3, completude, frescura e saúde do live (modbus ADR-023).", "panels": panels}

body = json.dumps(dash, indent=1, ensure_ascii=False)
out = ["# Quality dashboard of the modbus project (ADR-023; dashboards as code, ADR-022 D6). Grafana's sidecar loads every",
       "# ConfigMap labelled grafana_dashboard. Two read-only datasources: \"live-timescale\" (role grafana_live, ingest:",
       "# schema live, including live.g1_batches) and \"serving-pg\" (role grafana_serving, serving: schemas gold and quality).",
       "# Generated by scripts/modbus-dashboard-quality.py: change the script, not this file.",
       "apiVersion: v1", "kind: ConfigMap", "metadata:", "  name: dashboard-modbus-quality", "  namespace: ingest",
       "  labels: {grafana_dashboard: \"1\"}", "data:", "  modbus-quality.json: |"]
out += ["    " + line for line in body.splitlines()]
open(sys.argv[1] if len(sys.argv) > 1 else "projects/modbus/k8s/ingest/dashboard-quality.yaml", "w").write("\n".join(out) + "\n")
