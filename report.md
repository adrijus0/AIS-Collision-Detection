# AIS Collision Detection — Report

## Methodology

The goal was to identify the closest recorded approach between any two vessels in the Danish AIS dataset for December 2021, within 50 nautical miles of the study centre (55.225°N, 14.245°E). The data arrives as 31 separate daily CSV files, each around 500k–750k rows after spatial filtering.

The pipeline processes each day independently to keep Spark's working set bounded. For each day:

**Loading and cleaning.** The CSV is read into a Spark DataFrame with all columns cast to the right types. Rows with null MMSI, latitude, longitude, or timestamp are dropped immediately. Non-vessel MMSI ranges (SAR aircraft on 111xxxxxxx, aids to navigation on 99xxxxxxxx, emergency transponders on 970/972/974xxxxxxx) are filtered by MMSI prefix before any expensive operations run.

**Spatial and temporal filtering.** A bounding-box pre-filter cuts most rows cheaply, then the exact 50 nm haversine radius is applied in native Spark SQL (no Python UDF). Only December 2021 records are kept. Duplicates on (MMSI, timestamp) are dropped to handle base-station re-broadcasts.

**Two-cache split.** The spatially filtered DataFrame is cached before applying the SOG and navigational-status filters. This gives two cached copies: one with only moving, non-moored vessels (used for detection) and one with all valid pings (used for post-event trajectory queries). The reason for keeping the unfiltered copy is that a vessel that stopped after a collision would be excluded from the mobility-filtered set — we still want its post-event track to be visible in the output map.

**GPS anomaly removal.** Using Spark window functions partitioned by MMSI and ordered by timestamp, implied speed between consecutive pings is computed in native SQL. Pings implying more than 50 knots are discarded. The first ping per vessel has no predecessor and is always kept.

**Collision detection with bucketed self-join.** A naive cross-join of 600k rows generates ~180 billion candidate pairs. That isn't feasible. The approach here: assign each ping a 1-minute time bucket and a spatial bucket (lat/lon rounded to 0.02°, roughly 2.2 km per cell). The DataFrame is self-joined on matching (time, lat-cell, lon-cell) buckets using a sort-merge join. Only pairs in the same bucket at the same minute are compared, which reduces candidates to a manageable number. A 4-grid offset scheme (four overlapping grids shifted by half a bucket width in each direction) ensures pairs straddling a cell boundary still share a bucket in at least one of the four grids — avoiding false negatives at cell edges.

Exact haversine distances are computed only for this small candidate set, and pairs closer than 500 m are flagged for further evaluation.

**Convergence check.** Each candidate pair passes through six gates before being accepted:
1. Closest approach must be within 150 m (the 500 m threshold is intentionally wider to avoid missing events; the 150 m gate removes the tail of false positives).
2. Neither vessel may be within 1.5 km of a known harbour at event time — port manoeuvring produces the same kinematic signature as a collision.
3. At least one vessel must have been making way (SOG ≥ 3 kn) in the 15 minutes before the event.
4. The pair must not have been co-located for more than 10 minutes continuously, which would indicate mooring or rafting alongside.
5. Enough pre-event pings must be available to evaluate a trend (≥ 3 temporally matched pairs).
6. Average inter-vessel distance must be falling from the first half to the second half of the pre-event window — i.e., the vessels must be converging, not already at minimum distance and drifting apart.

Additionally, when post-event data is available, at least one vessel must show a speed drop of ≥ 2 knots. Pairs that pass through each other's AIS position at cruise speed are near-misses or track crossings, not impacts.

**Scoring.** Confirmed pairs are scored on four components, each 0–2, for a maximum of 8:
- Convergence strength (how sharply the gap closed)
- Course crossing angle (perpendicular headings score higher than parallel)
- Deceleration magnitude (combined SOG drop across both vessels)
- Close-approach bonus (< 100 m)

The highest-scoring pair across all 31 days is reported as the collision.

---

## Noise Filtering

**Null and out-of-range values.** Transmissions with missing MMSI or coordinates outside valid WGS-84 range, or the AIS sentinel values (lat 91, lon 181 meaning "position unavailable"), are dropped.

**Duplicate transmissions.** AIS messages are picked up by multiple shore stations and re-broadcast. Records sharing the same (MMSI, timestamp) are deduplicated to one.

**GPS cluster artifacts.** More than 3 vessels sharing the exact same (lat, lon, timestamp) are almost certainly relay duplicates in the feed, not real vessel positions.

**Non-vessel MMSI ranges.** SAR aircraft fly circular search patterns that mimic vessel convergence; aids-to-navigation (buoys, lightships) are fixed points; emergency transponders are personal devices. All are filtered by MMSI prefix.

**Stationary and moored vessels.** Vessels with SOG < 0.5 knots, or whose reported navigational status is anchored, moored, or aground, are excluded from detection. A stationary vessel sharing a spatial cell with a passing ship is not a collision.

**Vessel type exclusions.** Tugboats, pilot vessels, SAR vessels, coastguard, and ferries regularly approach and escort other ships as part of normal operations. These are excluded by ITU ship type code (types 21, 31, 32, 50–52, 55, 60–69). A name-based fallback catches vessels with missing or incorrect type codes.

**GPS jumps.** Consecutive pings for the same vessel sometimes imply impossible speeds (satellite errors, timestamp corruption). Any ping implying more than 50 knots between two consecutive positions is discarded.

**Harbour proximity.** Pairs where either vessel is near a known harbour are rejected. Docking manoeuvres look kinematically similar to collisions — deceleration, stop — but the vessel stays alongside for hours. A list of 14 known harbours in the study area (Bornholm, Swedish south coast) is used.

---

## Findings

The pipeline identified one confirmed collision event across December 2021:

| Field | Vessel 1 | Vessel 2 |
|-------|----------|----------|
| MMSI | 219021240 | 232018267 |
| Name | KARIN HOEJ | MV SCOT CARRIER |
| Timestamp | 2021-12-13 02:27:00 UTC | — |
| Position | 55.223°N, 14.244°E | (same cell) |
| Separation | ~4 m | — |
| Score | 4.93 / 8.0 | — |

The location is near Bornholm island, close to the study centre. A separation of 4 m is within AIS GPS accuracy — the vessels were reporting essentially the same position. Both showed sharp deceleration after the event, which drove the high score.

All per-day best candidates are saved in `output/candidates.csv`. The trajectory visualisation is saved as `output/trajectory_map.html` — open this file in any browser to view the interactive map. It shows the paths of both vessels over the full 20-minute window (10 minutes before and 10 minutes after the collision), with an orange marker at the closest approach point.

Results can be cross-referenced against a vessel registry such as MarineTraffic using the MMSI numbers.

---

## Limitations

**AIS coverage gaps.** AIS is line-of-sight VHF. Vessels in the open sea far from shore may not be received consistently, so some close approaches could be missing from the data entirely.

**Timestamp resolution.** Some vessels transmit every few minutes. Two ships could pass within 500 m between transmissions and go undetected.
