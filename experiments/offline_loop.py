"""Kafka olmadan kapalı çevrim denemesi: karar mantığını ve eşikleri SUMO içinde sınar.
Karar gecikmesi (L, sim saniyesi) ve parametreler komut satırından verilir."""
import argparse
import collections
import statistics as st
import sys
import xml.etree.ElementTree as ET
from multiprocessing import Pool
from pathlib import Path

import traci
import yaml
from sumolib import checkBinary

from decision.logic import JunctionController, Params

WINDOW = 5


def run(args):
    scen, seed, mode, params, latency = args
    tmap = yaml.safe_load(open("sumo/tls_map.yaml", encoding="utf-8"))["junctions"]
    out = Path("results/offline") / f"{scen}_{mode}_L{latency}_seed{seed}.xml"
    out.parent.mkdir(parents=True, exist_ok=True)
    traci.start([checkBinary("sumo"), "-c", "sumo/base.sumocfg", "-r", f"sumo/routes/{scen}.rou.xml",
                 "--seed", str(seed), "--tripinfo-output", str(out), "--no-step-log", "--no-warnings"],
                label=f"{scen}{mode}{latency}{seed}")
    conn = traci.getConnection(f"{scen}{mode}{latency}{seed}")
    lanes = {}
    for j, info in tmap.items():
        for g in ("g1", "g2"):
            lanes[(j, g)] = [f"{e}_{i}" for e in info["groups"][g]
                             for i in range(conn.edge.getLaneNumber(e))]
        conn.trafficlight.setProgram(info["tls_id"], "fixed")
        conn.trafficlight.setPhase(info["tls_id"], 0)
    ctrl = {j: JunctionController(j, params) for j in tmap}
    program = {j: "fixed" for j in tmap}
    prev = {j: 0 for j in tmap}
    pending, buf, switches = {}, collections.defaultdict(list), 0
    t = 0.0
    while conn.simulation.getMinExpectedNumber() > 0 and t < 5400:
        conn.simulationStep()
        t = conn.simulation.getTime()
        phase = {j: conn.trafficlight.getPhase(i["tls_id"]) for j, i in tmap.items()}
        if mode == "adaptive":
            for key, ls in lanes.items():
                buf[key].append(sum(conn.lane.getLastStepHaltingNumber(l) for l in ls))
            if int(t) % WINDOW == 0:
                for j in tmap:
                    q = {g: st.mean(buf[(j, g)]) if buf[(j, g)] else 0.0 for g in ("g1", "g2")}
                    for g in ("g1", "g2"):
                        buf[(j, g)].clear()
                    cmd = ctrl[j].update(q, t)
                    if cmd:
                        pending[j] = (t + latency, cmd["program_id"])
            for j in list(pending):
                avail, target = pending[j]
                if t < avail:
                    continue
                if target == program[j]:
                    del pending[j]
                elif phase[j] == 0 and prev[j] != 0:
                    tid = tmap[j]["tls_id"]
                    conn.trafficlight.setProgram(tid, target)
                    conn.trafficlight.setPhase(tid, 0)
                    program[j], phase[j], switches = target, 0, switches + 1
                    del pending[j]
        prev = phase
    conn.close()
    waits, loss, dur = [], [], []
    for ti in ET.parse(out).getroot().iter("tripinfo"):
        waits.append(float(ti.get("waitingTime")))
        loss.append(float(ti.get("timeLoss")))
        dur.append(float(ti.get("duration")))
    return scen, seed, st.mean(waits), st.mean(loss), st.mean(dur), len(waits), switches


def grid(params, latency, seeds=(1, 2, 3, 4, 5), modes=("fixed", "adaptive"), scens=("S1", "S2", "S3")):
    jobs = [(s, seed, m, params, latency) for s in scens for m in modes for seed in seeds]
    with Pool(4) as pool:
        res = pool.map(run, jobs)
    table = {}
    for (s, seed, m, _, _), r in zip(jobs, res):
        table.setdefault((s, m), []).append(r)
    return table


def report(table, title=""):
    print(title)
    for s in sorted({k[0] for k in table}):
        row = f"{s}: "
        base = None
        for m in ("fixed", "adaptive"):
            if (s, m) not in table:
                continue
            w = [r[2] for r in table[(s, m)]]
            sw = st.mean(r[6] for r in table[(s, m)])
            row += f"{m} bekleme={st.mean(w):6.1f}±{st.stdev(w):4.1f}  "
            if m == "fixed":
                base = st.mean(w)
            elif base:
                row += f"değişim={100 * (st.mean(w) - base) / base:+5.1f}%  geçiş/koşu={sw:4.1f}"
        print(row)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--latency", type=float, default=0)
    ap.add_argument("--high-in", type=float, default=Params.high_in)
    ap.add_argument("--high-out", type=float, default=Params.high_out)
    ap.add_argument("--n", type=int, default=Params.n_windows)
    ap.add_argument("--release", type=int, default=Params.release_windows)
    ap.add_argument("--min-interval", type=float, default=Params.min_interval_s)
    a = ap.parse_args()
    p = Params(high_in=a.high_in, high_out=a.high_out, n_windows=a.n,
               release_windows=a.release, min_interval_s=a.min_interval)
    report(grid(p, a.latency), f"L={a.latency}s {p}")
