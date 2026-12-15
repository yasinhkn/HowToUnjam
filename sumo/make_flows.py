import os
import subprocess

import yaml

NET = "sumo/net.final.net.xml"
cfg = yaml.safe_load(open("sumo/demand.yaml", encoding="utf-8"))
os.makedirs("sumo/routes", exist_ok=True)

for scen, rates in cfg["scenarios"].items():
    lines = ["<routes>", '  <vType id="car" vClass="passenger"/>']
    n = 0
    for grp, segs in rates.items():
        for origin, dest, share in cfg["groups"][grp]:
            for begin, end, vph in segs:
                if vph <= 0:
                    continue
                n += 1
                p = vph * share / 3600.0
                lines.append(
                    f'  <flow id="{scen}_{grp}_{n}" type="car" from="{origin}" to="{dest}" '
                    f'begin="{begin}" end="{end}" probability="{p:.6f}" '
                    f'departLane="best" departSpeed="max"/>')
    lines.append("</routes>")

    flows = f"sumo/routes/{scen}.flows.xml"
    out = f"sumo/routes/{scen}.rou.xml"
    with open(flows, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    subprocess.run(["duarouter", "-n", NET, "-r", flows, "-o", out,
                    "--ignore-errors", "--no-warnings", "--no-step-log"], check=True)

    n_out = open(out, encoding="utf-8").read().count("<flow ")
    status = "tamam" if n_out == n else "UYARI: bazı akışların rotası bulunamadı!"
    print(f"{scen}: {n} akış tanımlandı, {n_out} akış rotalandı ({status})")