from decision.logic import Params
from decision.service import DecisionService

RUN = "S2_adaptive_seed1"


def ind(g, q, wend, run=RUN, j="K1", sim=None, produced=None):
    d = {"run_id": run, "junction": j, "tls_id": "tls_" + j, "group": g, "avg_queue": q,
         "window_end_ms": wend, "last_ts_produced_ms": produced or wend - 100}
    if sim is not None:
        d["last_ts_sim"] = sim
    return d


def both(q1, q2, wend, **kw):
    return [ind("g1", q1, wend, **kw), ind("g2", q2, wend, **kw)]


def make(**p):
    return DecisionService(Params(**p), speed_factor=1.0, now_ms=lambda: 123456)


def test_waits_for_both_groups_before_deciding():
    s = make(n_windows=1, min_interval_s=0)
    assert s.handle(ind("g1", 9, 5000)) == []         # g2 henüz yok
    cmds = s.handle(ind("g2", 0, 5000))
    assert cmds and cmds[0]["program_id"] == "prio_g1"


def test_command_fields():
    s = make(n_windows=1, min_interval_s=0)
    s.handle(ind("g1", 9, 5000, produced=4900))
    c = s.handle(ind("g2", 0, 5000, produced=4950))[0]
    assert c["run_id"] == RUN and c["junction"] == "K1" and c["tls_id"] == "tls_K1"
    assert c["produced_ms"] == 4950 and c["decided_ms"] == 123456
    assert c["level"] == "high" and c["reason"].startswith("g1_high")


def test_ignores_fixed_runs_and_other_groups():
    s = make(n_windows=1, min_interval_s=0)
    assert [c for i in both(9, 0, 5000, run="S1_fixed_seed1") for c in s.handle(i)] == []
    assert s.handle(ind("all", 9, 5000)) == []


def test_runs_have_separate_state():
    s = make(n_windows=2, min_interval_s=0)
    for w in (5000, 10000):
        out = [c for i in both(9, 0, w, run="S1_adaptive_seed1") for c in s.handle(i)]
    assert out and out[0]["run_id"] == "S1_adaptive_seed1"
    # başka bir koşu sıfırdan başlar: tek pencere komut üretmez
    assert [c for i in both(9, 0, 5000, run="S1_adaptive_seed2") for c in s.handle(i)] == []


def test_min_interval_uses_last_ts_sim():
    s = make(n_windows=1, release_windows=1, min_interval_s=90)
    first = [c for i in both(9, 0, 5000, sim=100.0) for c in s.handle(i)]
    early = [c for i in both(0, 0, 10000, sim=130.0) for c in s.handle(i)]
    late = [c for i in both(0, 0, 15000, sim=195.0) for c in s.handle(i)]
    assert first and not early and late and late[0]["program_id"] == "fixed"


def test_sim_time_falls_back_to_wall_clock_when_missing():
    s = make(n_windows=1, release_windows=1, min_interval_s=90)
    [s.handle(i) for i in both(9, 0, 0)]                  # komut (t=0)
    assert [c for i in both(0, 0, 60_000) for c in s.handle(i)] == []   # 60 sn < 90
    assert [c for i in both(0, 0, 100_000) for c in s.handle(i)]        # 100 sn >= 90


def test_stale_windows_are_dropped():
    s = make()
    s.handle(ind("g1", 9, 1000))
    s.handle(ind("g1", 9, 100_000))
    assert all(k[2] >= 100_000 - 60_000 for k in s.pending)
