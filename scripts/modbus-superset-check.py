"""Do the Superset metrics say what the gold says? (modbus ADR-026 step 8: "each metric matches the reference SQL in a
week and in a shift, including an incomplete day"). Read-only; prints a table and exits 1 on any difference.

    python3 scripts/modbus-superset-check.py            # local cluster (KUBECONFIG, http://superset.localhost)

The reference never goes through the metric expressions of the datasets:
- one shift: the KPI columns the gold itself computed for that row (pipelines/src/gold/build.py);
- the week and the incomplete day: numerators and denominators summed here, in Python, from the raw rows of the gold
  views (read as postgres in the Postgres pod), so a wrong join (rows multiplied by the releases) shows up too.
"""
import base64
import importlib.util
import json
import math
import subprocess
import sys
from pathlib import Path

_spec = importlib.util.spec_from_file_location("dash", Path(__file__).with_name("modbus-superset-dashboard.py"))
dash = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dash)

COLS = ["production_date", "asset_id", "hours", "run_s", "fault_s", "no_data_s", "planned_with_data_s", "run_planned_s",
        "failures", "alarms", "energy_kwh", "energy_s", "volume_m3", "useful_kwh", "useful_basis_kwh", "complete",
        "coverage", "availability", "mtbf_h", "mttr_h", "alarms_per_24h_run", "kwh_per_m3", "efficiency", "cop"]
CHECKED = ["disponibilidade", "cobertura", "avarias", "mtbf_h", "mttr_h", "alarmes_24h", "energia_kwh", "kwh_m3", "cop",
           "rendimento"]


def rows(view: str, extra_cols=()) -> list[dict]:
    """The raw rows of a gold view, with the asset type (read as postgres: this is the reference, not Superset)."""
    cols = ", ".join([f"k.{c}" for c in COLS + list(extra_cols)] + ["a.asset_type"])
    sql = (f"SELECT coalesce(json_agg(t), '[]') FROM (SELECT {cols} FROM gold.{view} k JOIN gold.dim_asset a "
           f"ON a.release = k.release AND a.asset_id = k.asset_id) t")
    out = subprocess.run(["kubectl", "-n", "data", "exec", "postgres-0", "--", "psql", "-U", "postgres", "-d", "serving",
                          "-Atc", sql], check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def ratio(num, den):
    return None if not den else num / den


def reference(rs: list[dict]) -> dict:
    """ADR-026 §1.1, summed here from the rows."""
    s = lambda f, cond=lambda r: True: sum((r[f] or 0) for r in rs if cond(r))
    failures = s("failures")
    pump_ok = lambda r: (r["energy_s"] or 0) > 0 and (r["volume_m3"] or 0) > 0
    return {
        "disponibilidade": ratio(s("run_planned_s"), s("planned_with_data_s")),
        "cobertura": None if not rs else 1 - ratio(s("no_data_s"), sum(r["hours"] * 3600 for r in rs)),
        "avarias": failures,
        "mtbf_h": None if not failures else s("run_s") / 3600 / failures,
        "mttr_h": None if not failures else s("fault_s") / 3600 / failures,
        "alarmes_24h": ratio(s("alarms", lambda r: r["alarms"] is not None) * 86400,
                             s("run_s", lambda r: r["alarms"] is not None)),
        "energia_kwh": s("energy_kwh"),
        "kwh_m3": ratio(s("energy_kwh", pump_ok), s("volume_m3", pump_ok)),
        "cop": ratio(s("useful_kwh", lambda r: r["asset_type"] == "chiller"),
                     s("useful_basis_kwh", lambda r: r["asset_type"] == "chiller")),
        "rendimento": ratio(s("useful_kwh", lambda r: r["asset_type"] in ("pump", "motor")),
                            s("useful_basis_kwh", lambda r: r["asset_type"] in ("pump", "motor"))),
    }


def from_gold_row(r: dict) -> dict:
    """The KPIs the gold computed for one row (one asset, one shift)."""
    return {"disponibilidade": r["availability"], "cobertura": r["coverage"], "avarias": r["failures"],
            "mtbf_h": r["mtbf_h"], "mttr_h": r["mttr_h"], "alarmes_24h": r["alarms_per_24h_run"],
            "energia_kwh": r["energy_kwh"], "kwh_m3": r["kwh_per_m3"],
            "cop": r["cop"] if r["asset_type"] == "chiller" else None,
            "rendimento": r["efficiency"] if r["asset_type"] in ("pump", "motor") else None}


def superset(s, dataset: str, filters: list[dict]) -> dict:
    ds = s.find("dataset", "table_name", dataset)
    q = {"datasource": {"id": ds, "type": "table"}, "result_format": "json", "result_type": "full",
         "queries": [{"columns": [], "metrics": CHECKED, "filters": filters, "time_range": "No filter", "row_limit": 1}]}
    data = s.call("POST", "/api/v1/chart/data", q)["result"][0]["data"]
    return data[0] if data else {}


def same(a, b, rounded: bool = False) -> bool:
    """Equal; with rounded=True, equal once the Superset value is rounded like the gold stores its KPI columns (6
    decimals: half a unit of the 6th decimal is the most they can differ)."""
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=5.000001e-7 if rounded else 1e-9)


def main() -> int:
    s = dash.Superset(dash.BASE, base64.b64decode(subprocess.run(
        ["kubectl", "-n", "superset", "get", "secret", "superset", "-o", "jsonpath={.data.ADMIN_PASSWORD}"],
        check=True, capture_output=True, text=True).stdout).decode())
    day_rows, shift_rows = rows("kpi_asset_day"), rows("kpi_asset_shift", ["shift"])
    cases = []
    # 1. the whole week, per asset and all assets together
    for asset in sorted({r["asset_id"] for r in day_rows}) + [None]:
        rs = [r for r in day_rows if asset is None or r["asset_id"] == asset]
        f = [] if asset is None else [{"col": "asset_id", "op": "==", "val": asset}]
        cases.append((f"semana · {asset or 'todos'}", reference(rs), superset(s, dash.DATASETS["kpi_dia"][0], f)))
    # 2. one shift of each asset: the gold's own KPI columns for that row
    for asset in sorted({r["asset_id"] for r in shift_rows}):
        r = sorted((r for r in shift_rows if r["asset_id"] == asset and r["complete"] and r["failures"]),
                   key=lambda r: (r["production_date"], r["shift"]))
        r = r[0] if r else next(x for x in shift_rows if x["asset_id"] == asset and x["complete"])
        f = [{"col": "asset_id", "op": "==", "val": asset}, {"col": "production_date", "op": "==", "val": r["production_date"]},
             {"col": "shift", "op": "==", "val": r["shift"]}]
        cases.append((f"turno · {asset} {r['production_date']} {r['shift']}", from_gold_row(r),
                       superset(s, dash.DATASETS["kpi_turno"][0], f)))
    # 3. an incomplete day (complete = false), as the dashboard shows it
    inc = sorted({r["production_date"] for r in day_rows if not r["complete"]})
    if inc:
        rs = [r for r in day_rows if r["production_date"] == inc[0]]
        cases.append((f"dia incompleto · {inc[0]} todos", reference(rs),
                      superset(s, dash.DATASETS["kpi_dia"][0], [{"col": "production_date", "op": "==", "val": inc[0]}])))
    else:
        print("AVISO: nenhum dia incompleto nos dados")
    bad = 0
    for name, ref, got in cases:
        diffs = [m for m in CHECKED if not same(ref.get(m), got.get(m), rounded=name.startswith("turno"))]
        bad += bool(diffs)
        print(f"{'OK ' if not diffs else 'ERR'} {name}" + (f"  diferem: {[(m, ref.get(m), got.get(m)) for m in diffs]}" if diffs else ""))
    print(f"{len(cases)} casos, {bad} com diferenças")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
