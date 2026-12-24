"""results/<senaryo>_<mod>_seed<n>/ klasörlerinden metrikleri çıkarır; tablo ve grafik üretir.

Çıktılar (docs/results/): per_run.csv, summary.csv, summary.md, latency.csv, *.png
"""
import argparse
import json
import re
import statistics as st
import xml.etree.ElementTree as ET
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

RUN_RE = re.compile(r"^(S\d+)_(fixed|adaptive)_seed(\d+)$")

# metrik: (başlık, birim, küçük_iyi_mi)
METRICS = {
    "bekleme_s": ("Ortalama bekleme süresi", "s", True),
    "kuyruk_m": ("Ortalama toplam kuyruk uzunluğu", "m", True),
    "seyahat_s": ("Ortalama seyahat süresi", "s", True),
    "throughput_vph": ("Throughput", "araç/saat", False),
    "hiz_kmh": ("Ortalama hız", "km/s", False),
    "durus_sayisi": ("Araç başına duruş sayısı", "adet", True),
}


def trip_metrics(path):
    waits, durs, lens, stops, arrivals = [], [], [], [], []
    for t in ET.parse(path).getroot().iter("tripinfo"):
        waits.append(float(t.get("waitingTime")))
        durs.append(float(t.get("duration")))
        lens.append(float(t.get("routeLength")))
        stops.append(float(t.get("waitingCount")))
        arrivals.append(float(t.get("arrival")))
    n = len(durs)
    return {
        "arac": n,
        "bekleme_s": st.mean(waits),
        "seyahat_s": st.mean(durs),
        "hiz_kmh": sum(lens) / sum(durs) * 3.6,
        "durus_sayisi": st.mean(stops),
        "throughput_vph": n / max(arrivals) * 3600.0,
    }


def queue_metric(path):
    """Ağ geneli toplam kuyruk uzunluğunun (m) zaman ortalaması."""
    if not path.exists():
        return float("nan")
    steps, cur = [], 0.0
    for ev, el in ET.iterparse(path, events=("end",)):
        if el.tag == "lane":
            cur += float(el.get("queueing_length", 0))
        elif el.tag == "data":
            steps.append(cur)
            cur = 0.0
        el.clear()
    return st.mean(steps) if steps else float("nan")


def latency_rows(path, run, scen, seed):
    rows = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            e = json.loads(line)
            rows.append({"run": run, "senaryo": scen, "seed": seed, "junction": e["junction"],
                         "pipeline_ms": e.get("pipeline_latency_ms"), "apply_wait_ms": e.get("apply_wait_ms"),
                         "latency_ms": e.get("latency_ms"), "gecis": f'{e["old_program"]}->{e["new_program"]}'})
    return rows


def collect(results):
    runs, lats = [], []
    for d in sorted(Path(results).iterdir()):
        m = RUN_RE.match(d.name)
        if not m or not (d / "tripinfo.xml").exists():
            continue
        scen, mode, seed = m.group(1), m.group(2), int(m.group(3))
        row = {"senaryo": scen, "mod": mode, "seed": seed}
        row.update(trip_metrics(d / "tripinfo.xml"))
        row["kuyruk_m"] = queue_metric(d / "queue.xml")
        ev = latency_rows(d / "control_events.jsonl", d.name, scen, seed)
        row["plan_degisimi"] = len(ev)
        runs.append(row)
        lats += ev
    return pd.DataFrame(runs), pd.DataFrame(lats)


def summarize(df):
    rows = []
    for scen, g in df.groupby("senaryo"):
        fx, ad = g[g["mod"] == "fixed"], g[g["mod"] == "adaptive"]
        for key, (title, unit, low_good) in METRICS.items():
            r = {"senaryo": scen, "metrik": title, "birim": unit,
                 "sabit_ort": fx[key].mean(), "sabit_std": fx[key].std(),
                 "adaptif_ort": ad[key].mean() if len(ad) else float("nan"),
                 "adaptif_std": ad[key].std() if len(ad) else float("nan"),
                 "n_sabit": len(fx), "n_adaptif": len(ad), "iyilesme_yuzde": float("nan")}
            if len(ad) and r["sabit_ort"]:
                change = (r["adaptif_ort"] - r["sabit_ort"]) / r["sabit_ort"] * 100
                r["iyilesme_yuzde"] = -change if low_good else change   # + = adaptif daha iyi
                # aynı seed'ler üzerinden eşleştirilmiş fark
                both = fx.merge(ad, on="seed", suffixes=("_f", "_a"))
                if len(both) > 1:
                    pc = (both[key + "_a"] - both[key + "_f"]) / both[key + "_f"] * 100
                    pc = -pc if low_good else pc
                    r["eslesmis_ort"], r["eslesmis_std"] = pc.mean(), pc.std()
            rows.append(r)
    return pd.DataFrame(rows)


def to_markdown(summary):
    out = ["| Senaryo | Metrik | Sabit zamanlı | Adaptif | İyileşme % (+ = adaptif iyi) |", "|---|---|---|---|---|"]
    for _, r in summary.iterrows():
        imp = "-" if pd.isna(r.get("iyilesme_yuzde")) else f"{r['iyilesme_yuzde']:+.1f}"
        out.append(f"| {r['senaryo']} | {r['metrik']} ({r['birim']}) | {r['sabit_ort']:.1f} ± {r['sabit_std']:.1f} | "
                   f"{r['adaptif_ort']:.1f} ± {r['adaptif_std']:.1f} | {imp} |")
    return "\n".join(out)


def plots(df, summary, outdir):
    scens = sorted(df["senaryo"].unique())
    fig, axes = plt.subplots(2, 3, figsize=(15, 8))
    for ax, (key, (title, unit, _)) in zip(axes.flat, METRICS.items()):
        s = summary[summary["metrik"] == title].set_index("senaryo").reindex(scens)
        x = range(len(scens))
        ax.bar([i - 0.2 for i in x], s["sabit_ort"], 0.4, yerr=s["sabit_std"], capsize=3, label="Sabit zamanlı", color="#7f9cc4")
        ax.bar([i + 0.2 for i in x], s["adaptif_ort"], 0.4, yerr=s["adaptif_std"], capsize=3, label="Eşik tabanlı adaptif", color="#d9885b")
        ax.set_xticks(list(x))
        ax.set_xticklabels(scens)
        ax.set_title(f"{title} ({unit})")
        ax.grid(axis="y", alpha=0.3)
    axes[0][0].legend()
    fig.suptitle("Sabit zamanlı ve adaptif kontrol karşılaştırması (ortalama ± std, seed'ler üzerinden)")
    fig.tight_layout()
    fig.savefig(outdir / "karsilastirma_tum_metrikler.png", dpi=150)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(7, 4.5))
    s = summary[summary["metrik"] == METRICS["bekleme_s"][0]].set_index("senaryo").reindex(scens)
    x = range(len(scens))
    ax.bar([i - 0.2 for i in x], s["sabit_ort"], 0.4, yerr=s["sabit_std"], capsize=3, label="Sabit zamanlı", color="#7f9cc4")
    ax.bar([i + 0.2 for i in x], s["adaptif_ort"], 0.4, yerr=s["adaptif_std"], capsize=3, label="Eşik tabanlı adaptif", color="#d9885b")
    for i, sc in enumerate(scens):
        v = s.loc[sc, "iyilesme_yuzde"]
        if pd.notna(v):
            ax.text(i, max(s.loc[sc, "sabit_ort"], s.loc[sc, "adaptif_ort"]) * 1.08, f"{v:+.1f}%", ha="center")
    ax.set_xticks(list(x))
    ax.set_xticklabels(scens)
    ax.set_ylabel("Ortalama bekleme süresi (s)")
    ax.set_title("Bekleme süresi ve yüzde iyileşme")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(outdir / "bekleme_suresi.png", dpi=150)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    ap.add_argument("--out", default="docs/results")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    df, lat = collect(a.results)
    if df.empty:
        raise SystemExit("results/ altında koşu bulunamadı")
    summary = summarize(df)
    df.to_csv(out / "per_run.csv", index=False, encoding="utf-8")
    summary.to_csv(out / "summary.csv", index=False, encoding="utf-8")
    (out / "summary.md").write_text(to_markdown(summary) + "\n", encoding="utf-8")
    if not lat.empty:
        lat.to_csv(out / "latency.csv", index=False, encoding="utf-8")
        for col in ("pipeline_ms", "apply_wait_ms", "latency_ms"):
            v = lat[col].dropna()
            print(f"{col}: ort={v.mean():.0f} p95={v.quantile(0.95):.0f} maks={v.max():.0f} (n={len(v)})")
    plots(df, summary, out)
    print(to_markdown(summary))
    print(f"\nKoşu sayısı: {len(df)}  | yazıldı: {out}/")


if __name__ == "__main__":
    main()
