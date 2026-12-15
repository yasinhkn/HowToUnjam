import collections
import xml.etree.ElementTree as ET

for scen in ("S1", "S2", "S3"):
    exp = {}
    for f in ET.parse(f"sumo/routes/{scen}.rou.xml").getroot().iter("flow"):
        exp[f.get("id")] = float(f.get("probability")) * (float(f.get("end")) - float(f.get("begin")))
    got = collections.Counter()
    for t in ET.parse(f"results/test_{scen}.tripinfo.xml").getroot().iter("tripinfo"):
        got[t.get("id").rsplit(".", 1)[0]] += 1
    print(f"{scen}: beklenen ≈ {sum(exp.values()):.0f}, gerçekleşen = {sum(got.values())}")
    for fid, e in exp.items():
        if e >= 8 and got.get(fid, 0) < 0.5 * e:
            print(f"    EKSİK: {fid}  beklenen ≈ {e:.0f}, gelen = {got.get(fid, 0)}")