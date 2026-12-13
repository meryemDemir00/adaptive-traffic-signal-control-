import csv
import glob
import os
import re
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict

RESULTS_DIR = "experiments/results"
CH_URL = f"http://localhost:{os.getenv('CLICKHOUSE_PORT', '8123')}/"
CH_USER = os.getenv("CLICKHOUSE_USER", "traffic_user")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "traffic_pass")

def query_clickhouse(sql: str) -> list[dict]:
    params = urllib.parse.urlencode({
        "user": CH_USER,
        "password": CH_PASS,
    })
    body = (sql.strip() + "\nFORMAT CSVWithNames\n").encode("utf-8")
    req = urllib.request.Request(f"{CH_URL}?{params}", data=body, method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        text = resp.read().decode("utf-8")
    return list(csv.DictReader(text.splitlines()))

def export_system_metrics():
    sql = """
    SELECT
        m.run_id AS run_id,
        m.scenario AS scenario,
        m.mode AS mode,
        m.records_total AS records_total,
        m.windows AS windows,
        m.wall_seconds AS wall_seconds,
        m.records_per_sec AS records_per_sec,
        m.completeness_pct AS completeness_pct,
        coalesce(c.decisions, 0) AS applied_switches,
        coalesce(c.e2e_avg_ms, 0) AS e2e_avg_ms,
        coalesce(c.e2e_max_ms, 0) AS e2e_max_ms
    FROM
    (
        SELECT
            run_id,
            any(scenario) AS scenario,
            any(mode) AS mode,
            sum(n_records) AS records_total,
            count() AS windows,
            round((max(spark_out_at_ms) - min(last_produced_at_ms)) / 1000, 2) AS wall_seconds,
            round(sum(n_records) / greatest((max(spark_out_at_ms) - min(last_produced_at_ms)) / 1000, 0.001), 1) AS records_per_sec,
            round(100 * count() / (uniqExact(tls_id) * ((max(window_end_ms) - min(window_start_ms)) / any(window_end_ms - window_start_ms))), 1) AS completeness_pct
        FROM traffic.metrics
        WHERE startsWith(run_id, 'exp_') AND position(run_id, '_v3_') > 0
        GROUP BY run_id
    ) AS m
    LEFT JOIN
    (
        SELECT
            run_id,
            count() AS decisions,
            round(avg(applied_at_ms - source_produced_at_ms)) AS e2e_avg_ms,
            max(applied_at_ms - source_produced_at_ms) AS e2e_max_ms
        FROM traffic.control_events
        WHERE startsWith(run_id, 'exp_') AND position(run_id, '_v3_') > 0
        GROUP BY run_id
    ) AS c USING (run_id)
    ORDER BY scenario, mode, run_id
    """
    rows = query_clickhouse(sql)
    out_path = os.path.join(RESULTS_DIR, "system_metrics_summary.csv")
    fieldnames = [
        "run_id", "scenario", "mode", "records_total", "windows",
        "wall_seconds", "records_per_sec", "completeness_pct",
        "applied_switches", "e2e_avg_ms", "e2e_max_ms"
    ]
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return rows

def export_traffic_kpis():
    pattern = os.path.join(RESULTS_DIR, "exp_*_v3_s*_tripinfo.xml")
    files = sorted(glob.glob(pattern))
    rows = []
    rx = re.compile(r"^exp_(?P<scenario>.+)_(?P<mode>fixed|adaptive)_v3_s(?P<seed>\d+)_tripinfo\.xml$")
    for fp in files:
        fname = os.path.basename(fp)
        m = rx.match(fname)
        if not m:
            continue
        run_id = fname.replace("_tripinfo.xml", "")
        scenario = m.group("scenario")
        mode = m.group("mode")
        seed = int(m.group("seed"))

        tree = ET.parse(fp)
        root = tree.getroot()
        waits, losses, durations = [], [], []
        for trip in root.findall("tripinfo"):
            waits.append(float(trip.attrib["waitingTime"]))
            losses.append(float(trip.attrib["timeLoss"]))
            durations.append(float(trip.attrib["duration"]))

        n = len(durations)
        rows.append({
            "run_id": run_id,
            "scenario": scenario,
            "mode": mode,
            "seed": seed,
            "completed_vehicles": n,
            "avg_waiting_s": round(sum(waits) / n, 2) if n else 0.0,
            "avg_timeloss_s": round(sum(losses) / n, 2) if n else 0.0,
            "avg_duration_s": round(sum(durations) / n, 2) if n else 0.0,
        })

    rows.sort(key=lambda r: (r["scenario"], r["mode"], r["seed"]))
    out_path = os.path.join(RESULTS_DIR, "traffic_kpi_runs.csv")
    fieldnames = [
        "run_id", "scenario", "mode", "seed",
        "completed_vehicles", "avg_waiting_s", "avg_timeloss_s", "avg_duration_s"
    ]
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return rows

def print_summary(sys_rows, kpi_rows):
    print("\n=== 1. SISTEM METRIKLERI OZETI (v3 - 18 KOSU) ===")
    print(f"Toplam kosu: {len(sys_rows)}")
    comp_vals = [float(r["completeness_pct"]) for r in sys_rows]
    e2e_avgs = [float(r["e2e_avg_ms"]) for r in sys_rows if r["mode"] == "adaptive" and float(r["e2e_avg_ms"]) > 0]
    e2e_maxs = [float(r["e2e_max_ms"]) for r in sys_rows if r["mode"] == "adaptive" and float(r["e2e_max_ms"]) > 0]
    print(f"Tamlik (completeness_pct): min={min(comp_vals)}%, ort={sum(comp_vals)/len(comp_vals):.1f}%")
    if e2e_avgs:
        print(f"Adaptive E2E gecikme: ort={sum(e2e_avgs)/len(e2e_avgs):.1f} ms, max={max(e2e_maxs):.0f} ms")

    grouped = defaultdict(list)
    for r in kpi_rows:
        grouped[(r["scenario"], r["mode"])].append(r)

    print("\n=== 2. TRAFIK KPI KARSILASTIRMASI (FIXED vs ADAPTIVE - 3 SEED ORTALAMASI) ===")
    header = f"{'Senaryo':<15} | {'Mod':<8} | {'Arac':>6} | {'Bekleme (s)':>11} | {'Zaman Kaybi (s)':>15} | {'Sure (s)':>9}"
    print(header)
    print("-" * len(header))
    for sc in ["normal", "demand_surge", "lane_closure"]:
        stats = {}
        for md in ["fixed", "adaptive"]:
            items = grouped[(sc, md)]
            v = sum(x["completed_vehicles"] for x in items) / len(items)
            w = sum(x["avg_waiting_s"] for x in items) / len(items)
            tl = sum(x["avg_timeloss_s"] for x in items) / len(items)
            d = sum(x["avg_duration_s"] for x in items) / len(items)
            stats[md] = (v, w, tl, d)
            print(f"{sc:<15} | {md:<8} | {v:6.1f} | {w:11.2f} | {tl:15.2f} | {d:9.2f}")
        fv, fw, ftl, fd = stats["fixed"]
        av, aw, atl, ad = stats["adaptive"]
        dw = (aw - fw) / fw * 100
        dtl = (atl - ftl) / ftl * 100
        dd = (ad - fd) / fd * 100
        print(f"{sc:<15} | {'FARK %':<8} | {av-fv:+6.1f} | {dw:+10.2f}% | {dtl:+14.2f}% | {dd:+8.2f}%")
        print("-" * len(header))

if __name__ == "__main__":
    s_rows = export_system_metrics()
    k_rows = export_traffic_kpis()
    print_summary(s_rows, k_rows)