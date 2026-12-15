import math
import sys

import sumolib
import yaml

NET = "sumo/net.net.xml"
# her kavşağın düğüm numaralarından biri yeterli
KEYS = {"K1": "2345240875", "K2": "4622053955", "K3": "12862006207"}

net = sumolib.net.readNet(NET, withPrograms=True)
print(f"Ağdaki toplam TLS: {len(net.getTrafficLights())}\n")

info = {}
out = {"corridor_name": "Hoşdere Caddesi", "junctions": {}}
for k, key in KEYS.items():
    match = [t for t in net.getTrafficLights() if key in t.getID()]
    if len(match) != 1:
        sys.exit(f"{k}: '{key}' için {len(match)} eşleşme var, kontrol et")
    t = match[0]
    conns = t.getConnections()
    pts = [c[0].getEdge().getToNode().getCoord() for c in conns]
    xy = (sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts))
    info[k] = {"ins": {c[0].getEdge() for c in conns},
               "outs": {c[1].getEdge() for c in conns}, "xy": xy}
    out["junctions"][k] = {"tls_id": t.getID(), "links": len(t.getLinks())}
    print(f"{k}: {t.getID()}")
    print(f"    bağlantı={len(t.getLinks())}  gelen kenar={len(info[k]['ins'])}  "
          f"giden kenar={len(info[k]['outs'])}")
    for pid, prog in t.getPrograms().items():
        print(f"    program '{pid}': {[(p.duration, p.state) for p in prog.getPhases()]}")

print()
for a, b in (("K1", "K2"), ("K2", "K3")):
    d = math.dist(info[a]["xy"], info[b]["xy"])
    print(f"{a}-{b} kuş uçuşu mesafe: {d:.0f} m")


def best(a, b):
    cost = None
    for o in info[a]["outs"]:
        for i in info[b]["ins"]:
            res = net.getShortestPath(o, i, vClass="passenger")
            if res and res[0] and (cost is None or res[1] < cost):
                cost = res[1]
    return cost


print()
for a, b in (("K1", "K2"), ("K2", "K3"), ("K3", "K2"), ("K2", "K1")):
    c = best(a, b)
    print(f"{a} -> {b}:", "BAĞLANTI YOK" if c is None else f"yol var, yaklaşık {c:.0f} m")

with open("sumo/tls_map.yaml", "w", encoding="utf-8") as f:
    yaml.safe_dump(out, f, allow_unicode=True, sort_keys=False)
print("\nsumo/tls_map.yaml yazıldı")