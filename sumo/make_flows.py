import os
import sys

import sumolib
import yaml

NET = "sumo/net.final.net.xml"
cfg = yaml.safe_load(open("sumo/demand.yaml", encoding="utf-8"))
net = sumolib.net.readNet(NET)
os.makedirs("sumo/routes", exist_ok=True)

bad = 0
for grp, ods in cfg["groups"].items():
    for o, d, share in ods:
        res = net.getShortestPath(net.getEdge(o), net.getEdge(d), vClass="passenger")
        if not res or not res[0]:
            print(f"ROTA YOK: {grp}: {o} -> {d}")
            bad += 1
if bad:
    sys.exit("Rotası olmayan çiftleri demand.yaml'dan düzelt.")

for scen, rates in cfg["scenarios"].items():
    flows, n, expected = [], 0, 0.0
    for grp, segs in rates.items():
        for o, d, share in cfg["groups"][grp]:
            for begin, end, vph in segs:
                if vph <= 0:
                    continue
                n += 1
                p = vph * share / 3600.0
                expected += p * (end - begin)
                flows.append((begin,
                    f'  <flow id="{scen}_{grp}_{n}" type="car" from="{o}" to="{d}" '
                    f'begin="{begin}" end="{end}" probability="{p:.6f}" '
                    f'departLane="best" departSpeed="max"/>'))
    flows.sort(key=lambda x: x[0])        # SUMO için sıralama şart

    with open(f"sumo/routes/{scen}.rou.xml", "w", encoding="utf-8") as f:
        f.write('<routes>\n  <vType id="car" vClass="passenger"/>\n')
        f.write("\n".join(line for _, line in flows) + "\n</routes>\n")
    print(f"{scen}: {n} akış, beklenen araç ≈ {expected:.0f}")