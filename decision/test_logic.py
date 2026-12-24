from decision.logic import JunctionController, Params


def feed(ctrl, seq, t0=1000.0, dt=5.0):
    """seq: (q_g1, q_g2) listesi. Üretilen komutları (zaman, program) olarak döndürür."""
    out, t = [], t0
    for q1, q2 in seq:
        cmd = ctrl.update({"g1": q1, "g2": q2}, t)
        if cmd:
            out.append((t, cmd["program_id"]))
        t += dt
    return out


def test_no_change_when_traffic_is_low():
    c = JunctionController("K1")
    assert feed(c, [(1, 1)] * 20) == []


def test_needs_consecutive_windows_before_switching():
    c = JunctionController("K1", Params(n_windows=2))
    assert feed(c, [(8, 0)]) == []                       # tek pencere yetmez
    assert feed(c, [(8, 0)], t0=1005)[0][1] == "prio_g1"  # ikinci ardışık pencere


def test_single_spike_is_ignored():
    c = JunctionController("K1", Params(n_windows=2))
    assert feed(c, [(8, 0), (0, 0), (8, 0), (0, 0)]) == []


def test_hysteresis_keeps_high_between_thresholds():
    c = JunctionController("K1", Params(high_in=5, high_out=2.5, n_windows=2, min_interval_s=0))
    # 5'e çıkınca yüksek; 3 (çıkış eşiğinin üstünde) olunca yüksek kalır
    cmds = feed(c, [(6, 0), (6, 0), (3, 0), (3, 0), (3, 0), (3, 0)])
    assert [p for _, p in cmds] == ["prio_g1"]            # geri bırakma yok


def test_release_after_load_drops():
    c = JunctionController("K1", Params(n_windows=2, release_windows=3, min_interval_s=0))
    cmds = feed(c, [(8, 0)] * 2 + [(0, 0)] * 3)
    assert [p for _, p in cmds] == ["prio_g1", "fixed"]


def test_minimum_control_interval():
    c = JunctionController("K1", Params(n_windows=1, release_windows=1, min_interval_s=90))
    cmds = feed(c, [(8, 0), (0, 0), (0, 0), (0, 0)], t0=1000, dt=5)
    assert cmds == [(1000.0, "prio_g1")]                  # 90 sn dolmadan geri dönüş yok
    cmds = feed(c, [(0, 0)] * 20, t0=1020, dt=5)
    assert cmds and cmds[0][0] >= 1000 + 90 and cmds[0][1] == "fixed"


def test_side_street_priority_when_group2_is_dominant():
    c = JunctionController("K2", Params(n_windows=2, min_interval_s=0))
    assert feed(c, [(0, 8)] * 2)[-1][1] == "prio_g2"


def test_no_priority_when_both_groups_are_congested():
    c = JunctionController("K3", Params(n_windows=2, min_interval_s=0))
    assert feed(c, [(8, 7)] * 6) == []                    # ikisi de yoğunsa sabit kal
