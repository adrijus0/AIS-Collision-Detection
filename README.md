# AIS Vessel Collision Detection

Detects the closest recorded approach between two moving vessels in Danish AIS data for December 2021, within a 50 nautical mile radius of the Baltic Sea study area (55.225°N, 14.245°E). The pipeline runs inside Docker using PySpark for the heavy data processing and produces an interactive Folium map showing the collision trajectories.

---

## Contents

- [Last Run Results](#last-run-results)
- [Pre-Generated Output](#pre-generated-output)
- [Prerequisites](#prerequisites)
- [Data Setup](#data-setup)
- [Build and Run](#build-and-run)
- [Expected Output](#expected-output)
- [Verify the Results](#verify-the-results)
- [Project Structure](#project-structure)
- [How It Works](#how-it-works)

---

## Last Run Results

The pipeline was run on all 31 CSV files covering December 1–31, 2021.

**Collision Event**

| Field | Value |
|-------|-------|
| **Vessel 1 MMSI** | 219021240 |
| **Vessel 1 Name** | KARIN HOEJ |
| **Vessel 2 MMSI** | 232018267 |
| **Vessel 2 Name** | MV SCOT CARRIER |
| **Date & Time** | 2021-12-13 02:27:00 UTC |
| **Position** | 55.223°N, 14.244°E |
| **Distance** | 4.08 m |
| **Score** | 4.93 / 8.0 |

Two candidates passed all checks across the 31 days and are saved to `output/candidates.csv` (December 13 scored highest).

> The position is near Bornholm island in the southern Baltic Sea, roughly at the study centre. A separation of ~4 m is within AIS GPS accuracy — the vessels were at the same reported position. The pipeline rejects vessels docking at known harbour berths, which produce a similar kinematic signal but remain stationary for much longer afterwards.

---

## Pre-Generated Output

The `output/` folder in this repository contains the results from running the full pipeline on all 31 days of December 2021. These files are included so that the results can be reviewed without having to download the raw data and re-run the container.

| File | Description |
|------|-------------|
| `output/candidates.csv` | Two confirmed collision candidates found across the 31 days |
| `output/trajectory_map.html` | Interactive trajectory map — open in any browser |
| `output/run_log.txt` | Full console output from the pipeline run |

`candidates.csv` contains two events that passed all convergence and scoring checks:

| Day | Vessels | Distance | Score |
|-----|---------|----------|-------|
| Dec 13 | KARIN HOEJ / MV SCOT CARRIER | 4.08 m | **4.93** ← best |
| Dec 29 | TRAVELLER / BOLDER | 126.89 m | 4.41 |

The December 13 event scored highest and is reported as the primary collision. The trajectory map covers this event.

**To view the trajectory map**, open `output/trajectory_map.html` directly in a browser. It shows:
- A map centred near Bornholm (55.22°N, 14.24°E)
- A blue polyline for **KARIN HOEJ** and a red polyline for **MV SCOT CARRIER** over the ±10 minute window around the collision
- An orange marker at the closest approach point — click it for the full details popup

---

## Prerequisites

- Docker Desktop

---

## Data Setup

1. Download the daily AIS CSV files for **December 1–31, 2021** from [http://aisdata.ais.dk/](http://aisdata.ais.dk/).
2. Place all `.csv` files into the `Data/` folder. Files may go directly in `Data/` or inside a subfolder (e.g. `Data/aisdk-2021-12/`) — both layouts work.

The pipeline scans `Data/**/*.csv` recursively so the exact layout does not matter.

---

## Build and Run

**Option A — pull the pre-built image from Docker Hub:**

```bash
docker pull adrijus0/ais-collision-detection:latest
docker-compose up
```

**Option B — build locally from source:**

```bash
docker-compose build
docker-compose up
```

The container mounts `./Data` and `./output` so it reads your CSV files and writes results back to your host machine.

---

## Expected Output

Progress is printed for each day, then the final summary:

```
Found 31 CSV file(s) to process

[Day 1/31] aisdk-2021-12-01.csv
  Records in study area: 507,189
  Found 17 raw collision candidates — running convergence check...
  ...
  No candidates this day

[Day 13/31] aisdk-2021-12-13.csv
  Records in study area: 689,493
  Found 58 raw collision candidates — running convergence check...
  ...
  Candidate (score=4.93): KARIN HOEJ / MV SCOT CARRIER — 4.08 m

...

All candidates saved to: /app/output/candidates.csv

============================================================
COLLISION EVENT DETECTED
============================================================
  Vessel 1 MMSI     : 219021240
  Vessel 1 Name     : KARIN HOEJ
  Vessel 2 MMSI     : 232018267
  Vessel 2 Name     : MV SCOT CARRIER
  Timestamp         : 2021-12-13 02:27:00
  Latitude          : 55.223080
  Longitude         : 14.243707
  Distance (km)     : 0.004076
  Distance (m)      : 4.08
  Distance (nm)     : 0.002201
  Score             : 4.9343
============================================================

[Step 13] Loading trajectory data (3 file(s))...
[Step 14] Building map...
  Map saved to: /app/output/trajectory_map.html

Pipeline complete.
```

---

## Verify the Results

After the container exits, check:

1. **`output/candidates.csv`** — should contain two confirmed candidates (Dec 13 and Dec 29); Dec 13 has the highest score and is the reported collision.
2. **`output/trajectory_map.html`** — open in any browser. You should see:
   - A map centred near Bornholm (55.22°N, 14.24°E)
   - A blue polyline for KARIN HOEJ and a red polyline for MV SCOT CARRIER over the ±10 minute window
   - An orange marker at the closest approach point — click it for the popup with full details and score

---

## Project Structure

```
.
├── Data/                        # Place AIS CSV files here (not committed — see Data/README.txt)
├── output/
│   ├── candidates.csv           # Two confirmed collision candidates (Dec 13 scored highest)
│   ├── trajectory_map.html      # Interactive map — open in a browser to view trajectories
│   └── run_log.txt              # Full pipeline console output
├── src/
│   └── main.py                  # PySpark collision detection pipeline
├── Dockerfile                   # Container definition
├── docker-compose.yml           # Docker Compose config with volume mounts
├── requirements.txt             # Python dependencies (pyspark, folium)
├── README.md
└── report.md                    # Methodology, noise filtering, and findings
```

---

## How It Works

The pipeline processes each day's AIS CSV independently to keep memory usage bounded:

1. **Load & clean** — read CSV, cast types, drop rows missing MMSI/position/timestamp. Filter out non-vessel MMSI ranges (SAR aircraft, aids to navigation, emergency transponders).
2. **Spatial filter** — cheap bounding box first, then exact 50 nm haversine in native Spark SQL (no Python UDF). Remove GPS cluster artifacts: more than 3 vessels sharing an identical position and timestamp are treated as relay duplicates.
3. **Two caches** — cache one copy with SOG/status filters applied (moving vessels, for detection) and one without (for post-event trajectory queries, so a vessel that stopped after a collision is still visible).
4. **Anomaly removal** — discard pings implying > 50 knots between consecutive records using Spark window functions partitioned by MMSI.
5. **Collision detection** — bucketed self-join on 1-minute time buckets and 0.02° spatial cells avoids an O(n²) cross-join; exact haversine distances are computed only for candidate pairs. A 4-grid offset scheme eliminates boundary false-negatives.
6. **Convergence check** — six gates verify the pair was genuinely approaching: distance threshold, harbour proximity, underway speed, co-location duration, sufficient pre-event trajectory data, and actual convergence trend.
7. **Kinematic scoring** — confirmed pairs are scored on four signals (0–2 each, max 8): convergence strength, course crossing angle, speed drop, and close-approach proximity. Higher score = more collision-like.
8. **Global best** — the highest-scoring candidate across all 31 days is selected.
9. **Visualise** — trajectories for both vessels are extracted (±10 minutes around the event), interpolated to a 60-second grid, and plotted on an interactive Folium map.

See `report.md` for full methodology, noise filtering rationale, and computational efficiency details.
