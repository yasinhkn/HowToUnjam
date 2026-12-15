import collections
import glob
import statistics
import xml.etree.ElementTree as ET


def load(path):
    g = collections.defaultdict(list)
    for t in ET.parse(path).getroot().iter("tripinfo"):
        parts = t.get("id").rsplit(".", 1)[0].split("_")
        w = float(t.get("waitingTime"))
        g["_".join(parts[1:-1])].append(w)
        g["TÜMÜ"].append(w)
    return g


for scen in ("S1", "S2", "S3"):
    files = sorted(glob.glob(f"results/test_{scen}_seed*.tripinfo.xml"))
    per_seed = [load(f) for f in files]
    print(f"\n== {scen}  ({len(files)} seed) ==")
    for grp in sorted(per_seed[0], key=lambda k: (k != "TÜMÜ", k)):
        means = [statistics.mean(s[grp]) for s in per_seed if grp in s]
        n = statistics.mean(len(s[grp]) for s in per_seed if grp in s)
        sd = statistics.stdev(means) if len(means) > 1 else 0
        print(f"{grp:<10} araç≈{n:5.0f}  ort.bekleme={statistics.mean(means):6.1f} s  (seed std={sd:4.1f})")