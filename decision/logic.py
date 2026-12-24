"""Eşik tabanlı karar mantığı. Kafka'dan bağımsızdır, doğrudan test edilebilir."""
from dataclasses import dataclass

GROUPS = ("g1", "g2")
PRIO = {"g1": "prio_g1", "g2": "prio_g2"}


@dataclass
class Params:
    high_in: float = 5.0          # avg_queue >= bu değer: grup "yüksek" olur (giriş eşiği)
    high_out: float = 2.5         # avg_queue < bu değer: "yüksek"ten çıkar (hysteresis)
    mid_in: float = 3.0           # düşük/orta ayrımı (yalnızca raporlama etiketi)
    n_windows: int = 2            # öncelik programına geçmek için ardışık pencere sayısı
    release_windows: int = 4      # sabit programa dönmek için ardışık pencere sayısı
    min_interval_s: float = 90.0  # iki plan değişikliği arası en az simülasyon saniyesi
    dominance: float = 0.5        # öncelik vermek için diğer grubun kuyruğu < dominance * baskın kuyruk
    release_dominance: float = 0.8  # öncelik veren programda diğer grup bu orana ulaşınca bırak
    prio_groups: tuple = ("g1", "g2")  # hangi gruplara öncelik verilebilir


class JunctionController:
    """Tek kavşak için durum makinesi. Her pencerede update() çağrılır."""

    def __init__(self, junction, params=None):
        self.junction = junction
        self.p = params or Params()
        self.program = "fixed"          # son verilen karara göre geçerli program
        self.last_change = float("-inf")
        self.high = {g: False for g in GROUPS}
        self._cand = None
        self._stable = 0

    def level(self, g, q):
        if self.high[g]:
            return "high"
        return "mid" if q >= self.p.mid_in else "low"

    def _candidate(self, queues):
        p = self.p
        for g, other in (("g1", "g2"), ("g2", "g1")):
            if g not in p.prio_groups:
                continue
            q, qo = queues[g], queues[other]
            if self.program == PRIO[g]:
                # öncelik veriyoruz: grup yüksek kaldıkça ve diğer grup baskınlaşmadıkça sürdür
                if self.high[g] and qo < p.release_dominance * q:
                    return PRIO[g]
            elif self.high[g] and qo < p.dominance * q:
                return PRIO[g]
        return "fixed"

    def update(self, queues, now_s):
        """queues: {"g1": avg_queue, "g2": avg_queue}. Değişiklik gerekirse komut sözlüğü döndürür."""
        p = self.p
        for g in GROUPS:
            q = queues[g]
            if q >= p.high_in:
                self.high[g] = True
            elif q < p.high_out:
                self.high[g] = False

        cand = self._candidate(queues)
        if cand == self.program:
            self._cand, self._stable = None, 0
            return None
        if cand == self._cand:
            self._stable += 1
        else:
            self._cand, self._stable = cand, 1

        need = p.release_windows if cand == "fixed" else p.n_windows
        if self._stable < need or now_s - self.last_change < p.min_interval_s:
            return None

        trigger = "g1" if cand == "prio_g1" else "g2" if cand == "prio_g2" else None
        self.program = cand
        self.last_change = now_s
        self._cand, self._stable = None, 0
        if trigger:
            reason = f"{trigger}_high_{need}w"
            level = "high"
        else:
            reason = f"released_{need}w"
            level = self.level("g1", queues["g1"])
        return {"junction": self.junction, "program_id": cand, "level": level, "reason": reason}
