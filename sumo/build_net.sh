#!/usr/bin/env bash
# OpenStreetMap çıkarımından (sumo/osm_bbox.osm.xml) SUMO ağını yeniden üretir.
# Sonuç sumo/net.final.net.xml ile birebir aynıdır (doğrulandı). Depo kökünden çalıştırın.
set -euo pipefail
netconvert --osm-files sumo/osm_bbox.osm.xml -o sumo/net.net.xml \
  --geometry.remove --roundabouts.guess --ramps.guess \
  --junctions.join --junctions.join-dist 30 \
  --tls.join --tls.join-dist 40 \
  --tls.default-type static \
  --tls.unset "100076700,6397440841,cluster_4622053941_4622053942,cluster_4622053936_4622053937"
echo "Üretildi: sumo/net.net.xml (kalıcı sürüm: sumo/net.final.net.xml)"
