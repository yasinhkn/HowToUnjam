import sys

import traci
import yaml
from sumolib import checkBinary

tmap = yaml.safe_load(open("sumo/tls_map.yaml", encoding="utf-8"))["junctions"]
traci.start([checkBinary("sumo"), "-c", "sumo/base.sumocfg", "-r", "sumo/routes/S1.rou.xml",
             "--no-step-log", "--no-warnings"])
bad = 0
for j, info in tmap.items():
    prog = traci.trafficlight.getProgram(info["tls_id"])
    print(f"{j}: başlangıçta aktif program = {prog}")
    bad += prog != "fixed"
traci.close()
sys.exit("HATA: sabit zamanlı program aktif değil" if bad else 0)