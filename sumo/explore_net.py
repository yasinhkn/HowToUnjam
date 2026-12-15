import sumolib
import yaml
import sys

from pathlib import Path
lines = []
# mevcut print içeriklerini lines.append(...) olarak topla
Path("sumo/net_report.txt").write_text("\n".join(lines), encoding="utf-8")

NET = "sumo/net.final.net.xml"
net = sumolib.net.readNet(NET)
tmap = yaml.safe_load(open("sumo/tls_map.yaml", encoding="utf-8"))

TAG = {}
for k, j in tmap["junctions"].items():
    for g in ("g1", "g2"):
        for eid in j["groups"][g]:
            TAG[eid] = f"{k}{g}"


def cars(edges):
    return [e for e in edges if e.allows("passenger")]


def is_source(e):
    # başlangıç düğümüne, kendi ters yönü dışında araç giren kenar yok
    return not [x for x in cars(e.getFromNode().getIncoming())
                if x.getFromNode() != e.getToNode()]


def is_sink(e):
    return not [x for x in cars(e.getToNode().getOutgoing())
                if x.getToNode() != e.getFromNode()]


def latlon(node):
    x, y = node.getCoord()
    lon, lat = net.convertXY2LonLat(x, y)
    return f"{lat:.5f},{lon:.5f}"


edges = cars(net.getEdges())
sources = [e for e in edges if is_source(e) and e.getLength() >= 20]
sinks = [e for e in edges if is_sink(e) and e.getLength() >= 20]
print(f"{len(sources)} kaynak, {len(sinks)} çıkış\n")

print("== Kaynak kenarlar ve geçtikleri kavşak kolları ==")
for s in sources:
    rows = []
    for t in sinks:
        if t == s:
            continue
        res = net.getShortestPath(s, t, vClass="passenger")
        if not res or not res[0]:
            continue
        seq = []
        for e in res[0]:
            tag = TAG.get(e.getID())
            if tag and (not seq or seq[-1] != tag):
                seq.append(tag)
        rows.append((len(seq), res[1], t, seq))
    rows.sort(key=lambda r: (-r[0], r[1]))
    print(f"\n{s.getID()}  şerit={s.getLaneNumber()}  uzunluk={s.getLength():.0f} m  "
          f"hız={s.getSpeed()*3.6:.0f} km/s  {latlon(s.getFromNode())}")
    for n, cost, t, seq in rows[:3]:
        print(f"    -> {t.getID():<20} {cost:5.0f} m  {'>'.join(seq) or '(kavşak yok)'}")

print("\n== Çıkış kenarları ==")
for t in sinks:
    print(f"{t.getID():<22} şerit={t.getLaneNumber()}  {latlon(t.getToNode())}")