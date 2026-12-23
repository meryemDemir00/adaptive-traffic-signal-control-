import csv
import os
from collections import defaultdict
import matplotlib.pyplot as plt
import numpy as np

RESULTS_DIR = "experiments/results"
FIG_DIR = os.path.join(RESULTS_DIR, "figures")
os.makedirs(FIG_DIR, exist_ok=True)

plt.rcParams.update({
    "font.size": 10,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.grid": True,
    "grid.alpha": 0.25,
    "figure.dpi": 300,
})

def load_csv(name):
    with open(os.path.join(RESULTS_DIR, name), encoding="utf-8") as f:
        return list(csv.DictReader(f))

kpi_rows = load_csv("traffic_kpi_runs.csv")
sys_rows = load_csv("system_metrics_summary.csv")

scenarios = ["normal", "lane_closure", "demand_surge"]
sc_labels = ["Normal Akis\n(normal)", "Serit Kapanmasi\n(lane_closure)", "Ani Talep Artisi\n(demand_surge)"]

grouped = defaultdict(list)
for r in kpi_rows:
    grouped[(r["scenario"], r["mode"])].append(r)

def stats(metric):
    f_mean, f_std, a_mean, a_std = [], [], [], []
    for sc in scenarios:
        fv = [float(x[metric]) for x in grouped[(sc, "fixed")]]
        av = [float(x[metric]) for x in grouped[(sc, "adaptive")]]
        f_mean.append(np.mean(fv)); f_std.append(np.std(fv))
        a_mean.append(np.mean(av)); a_std.append(np.std(av))
    return np.array(f_mean), np.array(f_std), np.array(a_mean), np.array(a_std)

x = np.arange(len(scenarios))
w = 0.35
c_fixed = "#64748b"
c_adapt = "#0d9488"

# Grafik 1: Bekleme Suresi & Zaman Kaybi
fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
for ax, metric, title, ylabel in [
    (axes[0], "avg_waiting_s", "Ortalama Bekleme Suresi (s)", "Bekleme Suresi (sn)"),
    (axes[1], "avg_timeloss_s", "Ortalama Zaman Kaybi (s)", "Zaman Kaybi (sn)"),
]:
    fm, fs, am, a_s = stats(metric)
    b1 = ax.bar(x - w/2, fm, w, yerr=fs, capsize=4, label="Sabit (Fixed)", color=c_fixed)
    b2 = ax.bar(x + w/2, am, w, yerr=a_s, capsize=4, label="Adaptif (Adaptive)", color=c_adapt)
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(sc_labels)
    ax.legend()
    for i in range(len(scenarios)):
        diff = (am[i] - fm[i]) / fm[i] * 100
        y_top = max(fm[i] + fs[i], am[i] + a_s[i])
        ax.text(x[i], y_top + max(fm)*0.04, f"{diff:+.1f}%", ha="center", va="bottom",
                fontsize=9, fontweight="bold", color="#0f766e" if diff < 0 else "#b91c1c")
    ax.set_ylim(0, max(fm + fs) * 1.2)

plt.tight_layout()
plt.savefig(os.path.join(FIG_DIR, "kpi_waiting_and_timeloss_v3.png"))
plt.close()

# Grafik 2: Tamamlanan Arac Sayisi & Ortalama Seyahat Suresi
fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
for ax, metric, title, ylabel, higher_better in [
    (axes[0], "completed_vehicles", "Tamamlanan Arac Sayisi", "Arac Sayisi", True),
    (axes[1], "avg_duration_s", "Ortalama Yolculuk Suresi (s)", "Yolculuk Suresi (sn)", False),
]:
    fm, fs, am, a_s = stats(metric)
    ax.bar(x - w/2, fm, w, yerr=fs, capsize=4, label="Sabit (Fixed)", color=c_fixed)
    ax.bar(x + w/2, am, w, yerr=a_s, capsize=4, label="Adaptif (Adaptive)", color=c_adapt)
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(sc_labels)
    ax.legend()
    for i in range(len(scenarios)):
        diff = (am[i] - fm[i]) / fm[i] * 100
        y_top = max(fm[i] + fs[i], am[i] + a_s[i])
        good = (diff > 0) if higher_better else (diff < 0)
        ax.text(x[i], y_top + max(fm)*0.03, f"{diff:+.1f}%", ha="center", va="bottom",
                fontsize=9, fontweight="bold", color="#0f766e" if good else "#b91c1c")
    ax.set_ylim(0, max(fm + fs) * 1.18)

plt.tight_layout()
plt.savefig(os.path.join(FIG_DIR, "kpi_throughput_and_duration_v3.png"))
plt.close()

# Grafik 3: Adaptif Kosular E2E Sistem Gecikmesi ve Sinyal Degisim Sayisi
adapt_sys = [r for r in sys_rows if r["mode"] == "adaptive"]
adapt_sys.sort(key=lambda r: (scenarios.index(r["scenario"]), r["run_id"]))
labels = [r["run_id"].replace("exp_", "").replace("_adaptive_v3_", "\n") for r in adapt_sys]
e2e_avg = [float(r["e2e_avg_ms"]) for r in adapt_sys]
switches = [int(r["applied_switches"]) for r in adapt_sys]

fig, ax1 = plt.subplots(figsize=(10.5, 4.2))
idx = np.arange(len(adapt_sys))
bars = ax1.bar(idx, e2e_avg, width=0.52, color="#2563eb", alpha=0.85, label="Ort. E2E Gecikme (ms)")
ax1.axhline(10000, color="#dc2626", linestyle="--", linewidth=1.2, label="10 sn Pencere Siniri (10.000 ms)")
ax1.set_ylabel("Ortalama E2E Gecikme (ms)", color="#1d4ed8")
ax1.set_xticks(idx)
ax1.set_xticklabels(labels, fontsize=8.5)
ax1.set_ylim(0, 11500)

ax2 = ax1.twinx()
ax2.plot(idx, switches, color="#d97706", marker="o", linewidth=2, label="Uygulanan Plan Degisimi")
ax2.set_ylabel("Uygulanan Plan Degisimi (Adet)", color="#b45309")
ax2.grid(False)
ax2.set_ylim(0, 65)

lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax2.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", fontsize=8.5)
plt.title("Adaptif Koşullarda Uçtan Uca Sistem Gecikmesi ve Uygulanan Plan Değişimi (v3)")
plt.tight_layout()
plt.savefig(os.path.join(FIG_DIR, "system_e2e_latency_v3.png"))
plt.close()

print("Grafikler olusturuldu:", os.listdir(FIG_DIR))