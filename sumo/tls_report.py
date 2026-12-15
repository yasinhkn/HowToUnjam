import sys
import sumolib

path = sys.argv[1] if len(sys.argv) > 1 else "sumo/net.net.xml"
net = sumolib.net.readNet(path, withPrograms=True)

rows = []
for tls in net.getTrafficLights():
    conns = tls.getConnections()
    if not conns:
        continue
    pts = [c[0].getEdge().getToNode().getCoord() for c in conns]
    x = sum(p[0] for p in pts) / len(pts)
    y = sum(p[1] for p in pts) / len(pts)
    rows.append((x, y, tls.getID(), len(tls.getLinks())))

rows.sort()  # batı → doğu
print(f"{len(rows)} TLS\n")
prev = None
for x, y, tid, links in rows:
    d = "" if prev is None else f"  önceki TLS'e {((x-prev[0])**2 + (y-prev[1])**2) ** 0.5:6.0f} m"
    flag = "  <-- KÜÇÜK (yaya/tek ışık?)" if links < 8 else ""
    print(f"{tid[:45]:<45} bağlantı={links:>3}{d}{flag}")
    prev = (x, y)