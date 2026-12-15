import sys
import xml.etree.ElementTree as ET

root = ET.parse(sys.argv[1]).getroot()


def a(tag):
    el = root.find(tag)
    return el.attrib if el is not None else {}


v, t, tp = a("vehicles"), a("vehicleTripStatistics"), a("teleports")
print(f"yüklenen={v.get('loaded')}  eklenen={v.get('inserted')}  "
      f"ekleme bekleyen={v.get('waiting')}  ışınlanma={tp.get('total')}")
print(f"tamamlanan sefer={t.get('count')}")
for k, label in [("waitingTime", "ort. bekleme (s)"),
                 ("timeLoss", "ort. zaman kaybı (s)"),
                 ("duration", "ort. seyahat süresi (s)"),
                 ("departDelay", "ort. kalkış gecikmesi (s)"),
                 ("speed", "ort. hız (m/s)")]:
    print(f"{label:<28}{t.get(k)}")