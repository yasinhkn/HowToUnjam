import sys

import sumolib
import yaml

NET = "sumo/net.final.net.xml"
MAP = "sumo/tls_map.yaml"
PARAMS = "sumo/signal_params.yaml"
OUT = "sumo/tls_programs.add.xml"

with open(PARAMS, encoding="utf-8") as f:
    params = yaml.safe_load(f)
share, min_green = params["priority_share"], params["min_green"]

with open(MAP, encoding="utf-8") as f:
    tmap = yaml.safe_load(f)

net = sumolib.net.readNet(NET, withPrograms=True)
lines = ["<additional>"]

for k, j in tmap["junctions"].items():
    tls = net.getTLS(j["tls_id"])
    base = next(iter(tls.getPrograms().values()))
    phases = [(int(p.duration), p.state) for p in base.getPhases()]

    green_idx = [i for i, (_, s) in enumerate(phases) if "y" not in s.lower()]
    if len(green_idx) != 2:
        sys.exit(f"{k}: 2 yeşil faz bekleniyordu, {len(green_idx)} bulundu: {phases}")

    total_green = sum(phases[i][0] for i in green_idx)
    big = max(min_green, min(total_green - min_green, round(share * total_green)))
    small = total_green - big
    g1, g2 = green_idx

    # SUMO, ek dosyada EN SON tanımlanan programı başlangıçta aktif yapar;
    # sabit zamanlı referans program ("fixed") bu yüzden en sonda olmalı.
    variants = {
        "prio_g1": {g1: big, g2: small},
        "prio_g2": {g1: small, g2: big},
        "fixed": {},
    }
    for pid, override in variants.items():
        lines.append(f'  <tlLogic id="{tls.getID()}" type="static" programID="{pid}" offset="0">')
        for i, (d, s) in enumerate(phases):
            lines.append(f'    <phase duration="{override.get(i, d)}" state="{s}"/>')
        lines.append("  </tlLogic>")

    # her yaklaşma kolunu, çoğunlukla yeşil aldığı faza göre bir gruba ata
    by_edge = {}
    for in_lane, _, idx in tls.getConnections():
        by_edge.setdefault(in_lane.getEdge().getID(), []).append(idx)
    groups = {"g1": [], "g2": []}
    for edge, idxs in by_edge.items():
        s1 = sum(phases[g1][1][i] in "Gg" for i in idxs)
        s2 = sum(phases[g2][1][i] in "Gg" for i in idxs)
        groups["g1" if s1 >= s2 else "g2"].append(edge)

    j["cycle_s"] = sum(d for d, _ in phases)
    j["groups"] = groups
    print(f"{k}: çevrim={j['cycle_s']} sn, yeşil toplamı={total_green}, "
          f"öncelikli={big} / diğer={small}")
    print(f"    g1 kolları: {groups['g1']}")
    print(f"    g2 kolları: {groups['g2']}")

lines.append("</additional>")
with open(OUT, "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
with open(MAP, "w", encoding="utf-8") as f:
    yaml.safe_dump(tmap, f, allow_unicode=True, sort_keys=False)
print(f"\n{OUT} ve {MAP} yazıldı")