import sys
import os
import csv
import math
import datetime
import glob as file_glob
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import DoubleType

import folium


# ---- Step 1: Configuration ----

CENTER_LAT = 55.225000
CENTER_LON  = 14.245000
RADIUS_NM   = 50
RADIUS_KM   = 92.6        # 50 nm * 1.852 km/nm

BBOX_LAT_MIN = 54.392
BBOX_LAT_MAX = 56.058
BBOX_LON_MIN = 12.796
BBOX_LON_MAX = 15.694

MIN_SOG_KNOTS  = 0.5
MAX_JUMP_KNOTS = 50.0

COLLISION_DIST_KM      = 0.5   # candidate pool threshold (kept wide to avoid misses)
MAX_CONFIRMED_DIST_KM  = 0.15  # confirmed pairs must have approached within 150 m
VIZ_WINDOW_MINUTES     = 10

# Hard-gate thresholds for the rewritten collision detector
UNDERWAY_SOG_KN    = 3.0   # at least one vessel must reach this SOG before the approach
MAX_COLOCATION_MIN = 10    # if together this long, treat as mooring not collision
CLOSE_DIST_KM      = 0.10  # 100 m — primary separation threshold for scoring
DEBUG_DAY          = None   # set to e.g. "aisdk-2021-12-13.csv" to run a single day

CONVERGENCE_LOOKBACK_MIN    = 15   # look back this many minutes before the snapshot
CONVERGENCE_LOOKFORWARD_MIN = 10   # look forward this many minutes after the snapshot
CONVERGENCE_MIN_STEPS       = 3    # minimum trajectory points needed to judge a trend
MIN_PATH_KM                 = 0.1  # vessel must travel >= 100 m during lookback to be non-stationary

BUCKET_SIZE       = 0.02   # spatial bucket width in degrees (~2.2 km at 55° lat)
POST_STOP_PATH_KM = 0.5    # both vessels must travel < 500 m post-event to classify as hard stop

# Known harbours in the study area. Events within this radius of a harbour
# require the extended-stop check to confirm a collision (docking looks identical otherwise).
HARBOUR_DIST_KM = 1.5
HARBOUR_LOCATIONS = [
    # Bornholm — main harbours
    (55.1015, 14.7025, "Rønne"),
    (55.1836, 14.7057, "Hasle"),
    (55.2713, 14.7899, "Tejn"),
    (55.2776, 14.8039, "Allinge"),
    (55.2805, 14.7827, "Sandvig"),
    (55.2996, 14.7734, "Hammerhavn"),
    (55.2133, 14.9676, "Gudhjem"),
    (55.1340, 15.1483, "Svaneke"),
    (55.0647, 15.1374, "Nexø"),
    (55.1171, 15.0502, "Snogebæk"),
    # Christiansø (outlying island)
    (55.3198, 15.1929, "Christiansø"),
    # Swedish south coast
    (55.376, 13.158, "Trelleborg"),
    (55.430, 13.842, "Ystad"),
    (55.558, 14.359, "Simrishamn"),
    (55.622, 12.985, "Malmö/Limhamn"),
]

DATA_PATH        = "/app/data"
OUTPUT_PATH      = "/app/output/trajectory_map.html"
CANDIDATES_PATH  = "/app/output/candidates.csv"


# ---- Step 2: SparkSession ----

def build_spark_session():
    spark = (
        SparkSession.builder
        .appName("AIS_Collision_Detection")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.shuffle.partitions", "20")  # tuned for ~500K rows/day
        .config("spark.memory.fraction", "0.8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---- Native Spark SQL helper (no Python UDF overhead) ----

def haversine_sql(lat1, lon1, lat2, lon2):
    """Great-circle distance in km as a Spark Column expression."""
    d_phi = F.radians(lat2 - lat1)
    d_lam = F.radians(lon2 - lon1)
    phi1  = F.radians(lat1)
    phi2  = F.radians(lat2)
    a = (F.pow(F.sin(d_phi / 2), 2) +
         F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(d_lam / 2), 2))
    return F.lit(6371.0) * 2 * F.asin(F.sqrt(a))


def haversine_km(lat1, lon1, lat2, lon2):
    """Pure-Python great-circle distance in km (used in the convergence check)."""
    phi1  = math.radians(lat1)
    phi2  = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lam = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lam / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


# ---- Data cleaning functions ----

def rename_and_cast(df):
    """Normalise column names, cast types, parse timestamp, drop unusable rows."""
    df = (
        df
        .withColumnRenamed("# Timestamp",       "ts_raw")
        .withColumnRenamed("Timestamp",          "ts_raw")   # fallback if no '#' prefix
        .withColumnRenamed("MMSI",               "mmsi")
        .withColumnRenamed("Latitude",           "lat_raw")
        .withColumnRenamed("Longitude",          "lon_raw")
        .withColumnRenamed("SOG",                "sog_raw")
        .withColumnRenamed("COG",                "cog_raw")
        .withColumnRenamed("Navigational status","nav_status")
        .withColumnRenamed("Name",               "vessel_name")
        .withColumnRenamed("Ship type",          "vessel_type_code")  # ITU numeric type — used to exclude specific vessel categories
    )
    if "cog_raw" not in df.columns:
        df = df.withColumn("cog_raw", F.lit(None).cast("double"))
    df = (
        df
        .withColumn("lat",       df["lat_raw"].cast(DoubleType()))
        .withColumn("lon",       df["lon_raw"].cast(DoubleType()))
        .withColumn("sog",       df["sog_raw"].cast(DoubleType()))
        .withColumn("cog",       df["cog_raw"].cast(DoubleType()))
        .withColumn("timestamp", F.to_timestamp(F.col("ts_raw"), "dd/MM/yyyy HH:mm:ss"))
    )
    df = df.dropna(subset=["mmsi", "lat", "lon", "timestamp"])
    # MMSI=0 is a broadcast/invalid address in the AIS spec — drop those rows.
    df = df.filter(F.col("mmsi").cast("long") != 0)
    # Drop non-vessel MMSI ranges that appear in AIS feeds but are not ships:
    #   111xxxxxxx — SAR aircraft (fly circular search patterns, mimic vessel convergence)
    #   99xxxxxxxx — aids to navigation (buoys, lightships)
    #   970xxxxxxx — SAR transponders
    #   972xxxxxxx — man-overboard devices
    #   974xxxxxxx — EPIRBs
    mmsi_str = F.col("mmsi").cast("string")
    df = df.filter(
        ~mmsi_str.startswith("111") &
        ~mmsi_str.startswith("99")  &
        ~mmsi_str.startswith("970") &
        ~mmsi_str.startswith("972") &
        ~mmsi_str.startswith("974")
    )
    return df


def apply_spatial_filters(df):
    """
    Purely geometric and temporal filters: coordinate validity, date range, bounding box,
    dedup, haversine radius, GPS cluster artifact removal.

    Deliberately does NOT filter on SOG or navigational status. The output is safe to use
    for post-event trajectory queries because a vessel that stopped after a collision (SOG
    dropped to 0) will still appear here, while apply_mobility_filter removes it from
    candidate detection.
    """
    # AIS standard sentinel values meaning "position not available" — not real coordinates.
    df = df.filter((F.col("lat") != 91) & (F.col("lon") != 181))

    # Physically impossible coordinates
    df = df.filter(
        (F.col("lat") >= -90)  & (F.col("lat") <= 90) &
        (F.col("lon") >= -180) & (F.col("lon") <= 180)
    )

    # December 2021 only
    df = df.filter(
        (F.year(F.col("timestamp")) == 2021) & (F.month(F.col("timestamp")) == 12)
    )

    # Cheap bounding box before haversine
    df = df.filter(
        (F.col("lat") >= BBOX_LAT_MIN) & (F.col("lat") <= BBOX_LAT_MAX) &
        (F.col("lon") >= BBOX_LON_MIN) & (F.col("lon") <= BBOX_LON_MAX)
    )

    # Dedup — cheap on a single day's worth of data
    df = df.dropDuplicates(["mmsi", "timestamp"])

    # Precise 50 nm haversine radius filter (native SQL — no Python UDF)
    df = df.filter(
        haversine_sql(F.col("lat"), F.col("lon"), F.lit(CENTER_LAT), F.lit(CENTER_LON))
        <= RADIUS_KM
    )

    # Remove GPS cluster artifacts: more than 3 vessels sharing an identical lat/lon/timestamp
    # are almost certainly relay duplicates in the AIS feed, not real vessel positions.
    coord_counts = df.groupBy("lat", "lon", "timestamp").agg(
        F.count("mmsi").alias("coord_count")
    )
    df = df.join(coord_counts, ["lat", "lon", "timestamp"], "left")
    df = df.filter(F.col("coord_count") <= 3)
    df = df.drop("coord_count")

    return df


def apply_mobility_filter(df):
    """
    Filter to moving, non-excluded vessels only. Applied on top of apply_spatial_filters.

    Separated from apply_spatial_filters so the pre-mobility snapshot can be cached and
    queried for post-event trajectories — a vessel that stopped due to a collision would
    be dropped here (SOG = 0) but is still visible in the spatial-only snapshot.
    """
    # Stationary / moored / anchored vessels are not collision risks.
    # coalesce turns null nav_status into False so those vessels are kept.
    status_cond = F.lit(False)
    for stopped in ["anchor", "moored", "aground"]:
        status_cond = status_cond | F.coalesce(
            F.lower(F.col("nav_status")).contains(stopped), F.lit(False)
        )
    df = df.filter((F.col("sog") >= MIN_SOG_KNOTS) & (~status_cond))

    # Exclude vessel types that intentionally approach other ships — their close encounters
    # are operational, not collisions.  Affected types: tugboats (21/31/32), pilot vessels
    # (50), search-and-rescue (51), service vessels (52), law enforcement (55), ferries (60-69).
    # coalesce(..., False) keeps vessels where the type column is absent from the source data.
    if "vessel_type_code" in df.columns:
        excluded_types = [21, 31, 32, 50, 51, 52, 55] + list(range(60, 70))
        df = df.filter(
            ~F.coalesce(
                F.col("vessel_type_code").cast("int").isin(excluded_types),
                F.lit(False)
            )
        )

    # Name-based fallback: exclude rescue, coast guard, and pilot vessels that
    # may have missing or incorrect type codes in the source data.
    if "vessel_name" in df.columns:
        df = df.filter(
            ~F.coalesce(
                F.lower(F.col("vessel_name")).rlike("rescue|kbv|danpilot|lifeguard|lifeboat|pilot|lotse|loodse"),
                F.lit(False)
            )
        )

    return df


def filter_gps_anomalies(df):
    """
    Remove pings that imply physically impossible speed between consecutive positions.
    Uses window functions and native Spark SQL (no Python UDF).
    """
    w = Window.partitionBy("mmsi").orderBy("timestamp")

    df = df.withColumn("prev_lat", F.lag("lat").over(w))
    df = df.withColumn("prev_lon", F.lag("lon").over(w))
    df = df.withColumn("prev_ts",  F.lag("timestamp").over(w))
    df = df.withColumn(
        "elapsed_sec",
        F.col("timestamp").cast("long") - F.col("prev_ts").cast("long")
    )

    # Native SQL implied speed in knots — avoids row-by-row Python serialisation
    elapsed = F.col("elapsed_sec")
    implied_spd = F.when(
        elapsed.isNull() | (elapsed <= 0),
        F.lit(None).cast("double")
    ).otherwise(
        haversine_sql(F.col("prev_lat"), F.col("prev_lon"), F.col("lat"), F.col("lon"))
        / F.lit(1.852) / (elapsed / F.lit(3600.0))
    )
    df = df.withColumn("implied_spd", implied_spd)

    # Keep first pings (implied_spd is null) and pings within the speed threshold
    df = df.filter(F.col("implied_spd").isNull() | (F.col("implied_spd") <= MAX_JUMP_KNOTS))
    # Drop temp columns — they're only needed for the speed check and would otherwise
    # double the column count on both sides of the detect_collision self-join.
    df = df.drop("prev_lat", "prev_lon", "prev_ts", "elapsed_sec", "implied_spd")
    return df


def path_length_km(traj):
    """Total distance (km) a vessel traveled along its logged pings."""
    total = 0.0
    for i in range(1, len(traj)):
        total += haversine_km(traj[i-1].lat, traj[i-1].lon, traj[i].lat, traj[i].lon)
    return total


def nearest_harbour(lat, lon):
    """Return (name, dist_km) of the closest harbour, or (None, inf) if none within HARBOUR_DIST_KM."""
    best_name, best_dist = None, float("inf")
    for hlat, hlon, hname in HARBOUR_LOCATIONS:
        d = haversine_km(lat, lon, hlat, hlon)
        if d < best_dist:
            best_dist, best_name = d, hname
    if best_dist <= HARBOUR_DIST_KM:
        return best_name, best_dist
    return None, float("inf")


def evaluate_candidate(mmsi_1, mmsi_2, t_min, min_dist_km, traj_cache, post_cache):
    """
    Single entry-point replacing check_convergence + compute_kinematic_score.

    Returns (passed, score, verdict):
      passed  — False means the pair was rejected by a hard gate.
      score   — float 0–8, higher = more likely a real collision (only meaningful when passed).
      verdict — human-readable one-line reason string.
    """
    # Fast pre-screen: skip all trajectory work for pairs that never got close enough.
    # Ships are 10–200 m long; AIS GPS is ~50 m accurate.  298 m separation is not a collision.
    if min_dist_km > MAX_CONFIRMED_DIST_KM:
        return (False, 0.0,
                f"rejected: closest approach {min_dist_km*1000:.0f}m "
                f"> {MAX_CONFIRMED_DIST_KM*1000:.0f}m — not close enough for a collision")

    from datetime import timedelta

    PRE  = timedelta(minutes=15)
    POST = timedelta(minutes=10)

    def get_pre(mmsi):
        rows = traj_cache.get(mmsi, [])
        return sorted([r for r in rows if (t_min - PRE) <= r.timestamp <= t_min],
                      key=lambda r: r.timestamp)

    def get_post(mmsi):
        src = post_cache if post_cache is not None else traj_cache
        rows = src.get(mmsi, [])
        return sorted([r for r in rows if t_min < r.timestamp <= (t_min + POST)],
                      key=lambda r: r.timestamp)

    pre_1  = get_pre(mmsi_1)
    pre_2  = get_pre(mmsi_2)
    post_1 = get_post(mmsi_1)
    post_2 = get_post(mmsi_2)

    # ---- Gate 1: harbour proximity ----
    # Check EACH vessel's last known position individually.  Using the midpoint
    # fails when one vessel is in a harbour and the other is elsewhere (e.g. a
    # relay/ghost AIS ping) — the midpoint can fall outside any harbour buffer
    # even though the event is clearly harbour-side.
    def in_harbour(track):
        pos = track[-1] if track else None
        if pos is None:
            return None, float("inf")
        for hlat, hlon, hname in HARBOUR_LOCATIONS:
            d = haversine_km(pos.lat, pos.lon, hlat, hlon)
            if d <= HARBOUR_DIST_KM:
                return hname, d
        return None, float("inf")

    h1_name, h1_dist = in_harbour(pre_1)
    h2_name, h2_dist = in_harbour(pre_2)
    if h1_name is not None:
        return (False, 0.0, f"rejected: vessel 1 inside {h1_name} harbour ({h1_dist:.2f} km)")
    if h2_name is not None:
        return (False, 0.0, f"rejected: vessel 2 inside {h2_name} harbour ({h2_dist:.2f} km)")

    # ---- Gate 2: at least one vessel underway ----
    max_sog_1 = max((r.sog for r in pre_1 if r.sog is not None), default=0.0)
    max_sog_2 = max((r.sog for r in pre_2 if r.sog is not None), default=0.0)
    if max_sog_1 < UNDERWAY_SOG_KN and max_sog_2 < UNDERWAY_SOG_KN:
        return (False, 0.0,
                f"rejected: both stationary pre-event (max SOG {max_sog_1:.1f}/{max_sog_2:.1f} kn)")

    # ---- Gate 3: not a sustained co-location (mooring/rafting) ----
    # Include post pings so a pair already alongside before t_min and still there after is caught.
    combined_1 = pre_1 + post_1
    combined_2 = pre_2 + post_2
    close_moments = []
    for r1 in combined_1:
        if not combined_2:
            break
        nearest = min(combined_2, key=lambda r2: abs((r2.timestamp - r1.timestamp).total_seconds()))
        gap_s = abs((nearest.timestamp - r1.timestamp).total_seconds())
        if gap_s <= 90 and haversine_km(r1.lat, r1.lon, nearest.lat, nearest.lon) < COLLISION_DIST_KM:
            close_moments.append(r1.timestamp)
    if close_moments:
        duration = (max(close_moments) - min(close_moments)).total_seconds() / 60
        if duration > MAX_COLOCATION_MIN:
            return (False, 0.0,
                    f"rejected: sustained co-location {duration:.1f} min (mooring/rafting)")

    # ---- Gate 4: enough pre-event trajectory data ----
    if len(pre_1) < 3 or len(pre_2) < 3:
        return (False, 0.0,
                f"rejected: insufficient pre-event data ({len(pre_1)}/{len(pre_2)} pings)")

    # ---- Gate 5: convergence check ----
    distances = []
    for r1 in pre_1:
        nearest = min(pre_2, key=lambda r2: abs((r2.timestamp - r1.timestamp).total_seconds()))
        gap_s = abs((nearest.timestamp - r1.timestamp).total_seconds())
        if gap_s <= 90:
            distances.append(haversine_km(r1.lat, r1.lon, nearest.lat, nearest.lon))

    if len(distances) < 3:
        return (False, 0.0,
                "rejected: timestamps did not align (< 3 matched pairs)")

    mid = len(distances) // 2
    avg_first_half  = sum(distances[:mid]) / mid
    avg_second_half = sum(distances[mid:]) / (len(distances) - mid)

    if avg_first_half <= avg_second_half:
        return (False, 0.0,
                f"rejected: not converging (first-half avg {avg_first_half:.3f} km "
                f"<= second-half avg {avg_second_half:.3f} km)")

    min_dist_idx = distances.index(min(distances))
    if min_dist_idx < len(distances) * 0.4:
        return (False, 0.0,
                f"rejected: closest approach early in window (step {min_dist_idx + 1}/{len(distances)}), "
                f"vessels already diverging at t_min")

    if distances[0] < 0.15:
        return (False, 0.0,
                f"rejected: starting separation too small ({distances[0]:.3f} km), "
                f"likely always co-located")

    closure_km = distances[0] - min(distances)
    if closure_km < 0.08:
        return (False, 0.0,
                f"rejected: insufficient closure ({closure_km*1000:.0f} m < 80 m minimum)")

    # ---- Gate 6: post-event deceleration ----
    # A real collision causes at least one vessel to slow sharply.  Pairs that
    # cross within AIS GPS noise and continue at cruise speed are near-misses or
    # path crossings, not impacts.  Only applied when post-event pings exist for
    # at least one vessel (edge case: event at very end of day file).
    def sog_drop(pre, post):
        pre_sog  = [r.sog for r in pre  if r.sog is not None]
        post_sog = [r.sog for r in post if r.sog is not None]
        if not pre_sog or not post_sog:
            return 0.0
        return max(0.0, sum(pre_sog) / len(pre_sog) - sum(post_sog) / len(post_sog))

    sog_drop_1 = sog_drop(pre_1, post_1)
    sog_drop_2 = sog_drop(pre_2, post_2)
    has_post_data = (
        len([r for r in post_1 if r.sog is not None]) >= 2 or
        len([r for r in post_2 if r.sog is not None]) >= 2
    )
    MIN_DECEL_KN = 2.0
    if has_post_data and sog_drop_1 < MIN_DECEL_KN and sog_drop_2 < MIN_DECEL_KN:
        return (False, 0.0,
                f"rejected: both vessels maintained speed post-event "
                f"(drops {sog_drop_1:.1f}/{sog_drop_2:.1f} kn, need >= {MIN_DECEL_KN:.1f} kn for at least one)")

    # ---- Scoring ----

    # Component 1: convergence strength (0–2)
    conv_score = min((avg_first_half - min_dist_km) / max(avg_first_half, 0.001), 1.0) * 2.0

    # Component 2: course crossing (0–2)
    def track_bearing(track):
        if len(track) < 2:
            return None
        r0, r1 = track[0], track[-1]
        dlon = math.radians(r1.lon - r0.lon)
        la0, la1 = math.radians(r0.lat), math.radians(r1.lat)
        x = math.sin(dlon) * math.cos(la1)
        y = math.cos(la0) * math.sin(la1) - math.sin(la0) * math.cos(la1) * math.cos(dlon)
        return math.degrees(math.atan2(x, y)) % 360

    b1 = track_bearing(pre_1)
    b2 = track_bearing(pre_2)
    if b1 is not None and b2 is not None:
        cog_diff = abs(b1 - b2) % 360
        if cog_diff > 180:
            cog_diff = 360 - cog_diff
        cog_score = min(cog_diff / 90.0, 1.0) * 2.0
    else:
        cog_diff  = 0.0
        cog_score = 0.0

    # Cross-check with reported COG if available (note only, does not override score).
    cog_crosscheck = ""
    for track_label, track in [("v1", pre_1), ("v2", pre_2)]:
        cog_vals = [r.cog for r in track if getattr(r, "cog", None) is not None
                    and not math.isnan(r.cog)]
        if len(cog_vals) >= 2:
            avg_reported = sum(cog_vals) / len(cog_vals)
            cog_crosscheck += f" {track_label}_reported_cog={avg_reported:.0f}deg"

    # Component 3: abrupt deceleration at t_min (0–2) — uses sog_drop_1/2 from Gate 6
    drop_score = min((sog_drop_1 + sog_drop_2) / 10.0, 1.0) * 2.0

    # Component 4: close approach bonus (0–2)
    close_score = max(0.0, (CLOSE_DIST_KM - min_dist_km) / CLOSE_DIST_KM) * 2.0

    score = conv_score + cog_score + drop_score + close_score

    verdict = (f"kept: score={score:.2f} "
               f"[conv={conv_score:.1f} cog={cog_score:.1f} "
               f"decel={drop_score:.1f} close={close_score:.1f}] "
               f"min_dist={min_dist_km*1000:.0f}m "
               f"converged {distances[0]:.3f}->{min(distances):.3f}km "
               f"cog_diff={cog_diff:.0f}deg"
               + cog_crosscheck)

    return (True, score, verdict)


def detect_collision(df):
    """
    Efficient collision detection using time-bucket + spatial-bucket self-join.

    Strategy:
      1. Assign each ping a 1-minute time bucket and a spatial bucket.
      2. Use a 4-grid approach: each ping is assigned to 4 overlapping grids offset
         by half a bucket step.  This guarantees that any two pings within
         BUCKET_SIZE/2 ≈ 1.1 km share at least one bucket key, eliminating the
         boundary false-negative present in a single-grid scheme.
      3. Self-join on EQUALITY of bucket keys — Spark uses sort-merge (O(n log n)).
      4. Compute exact haversine only on those candidates; filter to < COLLISION_DIST_KM.
    """
    df = df.withColumn("time_bucket", F.date_trunc("minute", F.col("timestamp")))

    # Build 4 overlapping grids: offsets (0,0), (half,0), (0,half), (half,half).
    # A pair of pings straddling any single-grid boundary will share the key from
    # whichever offset grid straddles that boundary differently.
    half = BUCKET_SIZE / 2   # 0.01°
    grid_parts = []
    for dlat, dlon in [(0.0, 0.0), (half, 0.0), (0.0, half), (half, half)]:
        g = df.withColumn(
            "lat_bucket",
            F.round((F.col("lat") + F.lit(dlat)) / F.lit(BUCKET_SIZE), 0) * F.lit(BUCKET_SIZE)
        ).withColumn(
            "lon_bucket",
            F.round((F.col("lon") + F.lit(dlon)) / F.lit(BUCKET_SIZE), 0) * F.lit(BUCKET_SIZE)
        )
        grid_parts.append(g)

    multi_grid = grid_parts[0]
    for g in grid_parts[1:]:
        multi_grid = multi_grid.union(g)

    # Cache the 4× expanded dataframe so both join sides read from the same materialised copy.
    multi_grid = multi_grid.cache()
    multi_grid.count()

    a = multi_grid.alias("a")
    b = multi_grid.alias("b")

    # Equality join on time + spatial bucket → sort-merge (O(n log n)).
    # mmsi_a < mmsi_b prevents double-counting.  Pairs found via multiple grids are
    # collapsed by the deduplication step below.
    candidates = a.join(
        b,
        (F.col("a.time_bucket") == F.col("b.time_bucket")) &
        (F.col("a.lat_bucket")  == F.col("b.lat_bucket"))  &
        (F.col("a.lon_bucket")  == F.col("b.lon_bucket"))  &
        (F.col("a.mmsi") < F.col("b.mmsi"))
    ).select(
        F.col("a.mmsi").alias("mmsi_1"),
        F.col("b.mmsi").alias("mmsi_2"),
        F.coalesce(F.col("a.vessel_name"), F.lit("Unknown")).alias("name_1"),
        F.coalesce(F.col("b.vessel_name"), F.lit("Unknown")).alias("name_2"),
        F.col("a.time_bucket").alias("collision_time_bucket"),
        F.col("a.lat").alias("lat_1"),
        F.col("a.lon").alias("lon_1"),
        F.col("b.lat").alias("lat_2"),
        F.col("b.lon").alias("lon_2"),
    )

    candidates = candidates.withColumn(
        "pair_dist_km",
        haversine_sql(F.col("lat_1"), F.col("lon_1"), F.col("lat_2"), F.col("lon_2"))
    )

    collisions = candidates.filter(F.col("pair_dist_km") < COLLISION_DIST_KM)

    # Collect ALL pairs below threshold, sorted by distance.
    all_close_pairs = collisions.orderBy(F.col("pair_dist_km").asc()).collect()

    # Deduplicate by (mmsi_1, mmsi_2): keep only the closest snapshot per unique pair.
    # The 4-grid union means each pair can appear up to 4× per shared bucket-minute;
    # combined with the multi-minute bucket window a pair can appear hundreds of times.
    seen_pairs = set()
    unique_candidates = []
    for row in all_close_pairs:  # sorted asc → first occurrence = minimum distance
        key = (row.mmsi_1, row.mmsi_2)
        if key not in seen_pairs:
            seen_pairs.add(key)
            unique_candidates.append(row)

    # multi_grid stays cached so evaluate_candidate can query trajectory history.
    # Caller must call unpersist() after the evaluation pass.
    return unique_candidates, multi_grid


def interpolate_track(raw_rows, interval_seconds=60, max_gap_seconds=600):
    """
    Interpolate sparse AIS pings onto a regular time grid for smoother visualisation.

    interval_seconds : target spacing between output points (default 60 s)
    max_gap_seconds  : gaps larger than this are NOT interpolated across — the vessel
                       may have changed course during a long silence (default 10 min)
    Returns a list of (timestamp, lat, lon) tuples on the regular grid.
    """
    # Fewer than 3 pings — not enough to interpolate reliably, return as-is.
    if len(raw_rows) < 3:
        return [(r.timestamp, r.lat, r.lon) for r in raw_rows]

    result = []

    for i in range(len(raw_rows) - 1):
        r0 = raw_rows[i]
        r1 = raw_rows[i + 1]
        t0 = r0.timestamp
        t1 = r1.timestamp
        gap_sec = (t1 - t0).total_seconds()

        result.append((t0, r0.lat, r0.lon))

        # Do not interpolate across large gaps — vessel heading is unknown during silence.
        if gap_sec > max_gap_seconds:
            continue

        steps = int(gap_sec // interval_seconds)
        for s in range(1, steps):
            frac = (s * interval_seconds) / gap_sec
            ilat = r0.lat + frac * (r1.lat - r0.lat)
            ilon = r0.lon + frac * (r1.lon - r0.lon)
            its  = t0 + datetime.timedelta(seconds=s * interval_seconds)
            result.append((its, ilat, ilon))

    last = raw_rows[-1]
    result.append((last.timestamp, last.lat, last.lon))
    return result


def extract_trajectories(spark, traj_files, details):
    """
    Load raw pings for the two collision vessels in the ±10 min window,
    then interpolate each track to a 60-second grid for a smooth visualisation.
    Intentionally skips the SOG/stationary filter so the full track is shown
    even if a vessel slowed down around the collision event.
    """
    from datetime import timedelta
    ts = details["collision_ts"]
    window_start = ts - timedelta(minutes=VIZ_WINDOW_MINUTES)
    window_end   = ts + timedelta(minutes=VIZ_WINDOW_MINUTES)

    mmsi_1 = details["mmsi_1"]
    mmsi_2 = details["mmsi_2"]

    df = spark.read.option("header", "true").option("inferSchema", False).csv(traj_files)
    df = rename_and_cast(df)

    # Basic validity only — no speed or state filters so we get the full track
    df = df.filter(
        (F.col("lat") >= -90) & (F.col("lat") <= 90) &
        (F.col("lon") >= -180) & (F.col("lon") <= 180)
    )
    df = df.filter(
        ((F.col("mmsi") == mmsi_1) | (F.col("mmsi") == mmsi_2)) &
        (F.col("timestamp") >= window_start) &
        (F.col("timestamp") <= window_end)
    )

    rows = df.orderBy("mmsi", "timestamp").select("mmsi", "timestamp", "lat", "lon").collect()

    raw_rows_1 = [r for r in rows if r["mmsi"] == mmsi_1]
    raw_rows_2 = [r for r in rows if r["mmsi"] == mmsi_2]

    # Interpolate to 60-second grid; fall back to raw points if fewer than 2 pings
    if len(raw_rows_1) < 2:
        track_1 = [(r["lat"], r["lon"]) for r in raw_rows_1]
    else:
        track_1 = [(lat, lon) for (_ts, lat, lon) in interpolate_track(raw_rows_1)]

    if len(raw_rows_2) < 2:
        track_2 = [(r["lat"], r["lon"]) for r in raw_rows_2]
    else:
        track_2 = [(lat, lon) for (_ts, lat, lon) in interpolate_track(raw_rows_2)]

    print(f"  Trajectory points — vessel 1: {len(raw_rows_1)} raw → {len(track_1)} interpolated, "
          f"vessel 2: {len(raw_rows_2)} raw → {len(track_2)} interpolated")
    return track_1, track_2


def find_polyline_intersection(track_1, track_2):
    """Return (lat, lon) where the two polylines geometrically cross, or None."""
    def seg_intersect(p1, p2, p3, p4):
        lat1, lon1 = p1;  lat2, lon2 = p2
        lat3, lon3 = p3;  lat4, lon4 = p4
        denom = (lon1-lon2)*(lat3-lat4) - (lat1-lat2)*(lon3-lon4)
        if abs(denom) < 1e-12:
            return None
        t = ((lon1-lon3)*(lat3-lat4) - (lat1-lat3)*(lon3-lon4)) / denom
        u = -((lon1-lon2)*(lat1-lat3) - (lat1-lat2)*(lon1-lon3)) / denom
        if 0.0 <= t <= 1.0 and 0.0 <= u <= 1.0:
            return (lat1 + t*(lat2-lat1), lon1 + t*(lon2-lon1))
        return None

    for i in range(len(track_1) - 1):
        for j in range(len(track_2) - 1):
            pt = seg_intersect(track_1[i], track_1[i+1], track_2[j], track_2[j+1])
            if pt is not None:
                return pt
    return None


def build_visualization(details, track_1, track_2, output_path):
    """Produce a Folium HTML map with both trajectories and collision marker."""
    collision_lat = details["collision_lat"]
    collision_lon = details["collision_lon"]
    name_1 = details["name_1"]
    name_2 = details["name_2"]

    # Snap the marker to the exact visual crossing of the two polylines.
    intersection = find_polyline_intersection(track_1, track_2)
    if intersection:
        collision_lat, collision_lon = intersection

    fmap = folium.Map(location=[collision_lat, collision_lon], zoom_start=13, tiles="CartoDB positron")

    if len(track_1) >= 2:
        folium.PolyLine(
            locations=track_1, color="blue", weight=3,
            tooltip=f"Vessel 1: {name_1} (MMSI {details['mmsi_1']})"
        ).add_to(fmap)

    if len(track_2) >= 2:
        folium.PolyLine(
            locations=track_2, color="red", weight=3,
            tooltip=f"Vessel 2: {name_2} (MMSI {details['mmsi_2']})"
        ).add_to(fmap)

    if track_1:
        folium.CircleMarker(
            location=track_1[0], radius=6, color="blue",
            fill=True, fill_color="lightgreen", tooltip=f"Start (-10 min): {name_1}"
        ).add_to(fmap)
        folium.CircleMarker(
            location=track_1[-1], radius=6, color="blue",
            fill=True, fill_color="blue", tooltip=f"End (+10 min): {name_1}"
        ).add_to(fmap)

    if track_2:
        folium.CircleMarker(
            location=track_2[0], radius=6, color="red",
            fill=True, fill_color="lightgreen", tooltip=f"Start (-10 min): {name_2}"
        ).add_to(fmap)
        folium.CircleMarker(
            location=track_2[-1], radius=6, color="red",
            fill=True, fill_color="red", tooltip=f"End (+10 min): {name_2}"
        ).add_to(fmap)

    popup_html = (
        f"<b>Collision Event</b><br>"
        f"Vessel 1: {name_1} ({details['mmsi_1']})<br>"
        f"Vessel 2: {name_2} ({details['mmsi_2']})<br>"
        f"Time: {details['collision_ts']}<br>"
        f"Distance: {details['dist_km']*1000:.2f} m ({details['dist_km']/1.852:.6f} nm)<br>"
        f"Score: {details.get('score', 'n/a')}"
    )
    folium.CircleMarker(
        location=[collision_lat, collision_lon],
        radius=10,
        color="orange",
        fill=True,
        fill_color="orange",
        fill_opacity=0.8,
        popup=folium.Popup(popup_html, max_width=300),
        tooltip="Collision Event"
    ).add_to(fmap)

    fmap.save(output_path)
    print(f"  Map saved to: {output_path}")


# ---- Main pipeline ----

def main():
    print(f"=== Run started at {datetime.datetime.now()} ===")

    spark = build_spark_session()

    # ---- Step 3: Discover daily CSV files ----
    csv_files = sorted(file_glob.glob(f"{DATA_PATH}/**/*.csv", recursive=True))
    if not csv_files:
        csv_files = sorted(file_glob.glob(f"{DATA_PATH}/*.csv"))

    print(f"Found {len(csv_files)} CSV file(s) to process\n")

    if not csv_files:
        print("No CSV files found in /app/data — place AIS files there and re-run.")
        spark.stop()
        sys.exit(1)

    if DEBUG_DAY:
        csv_files = [f for f in csv_files if os.path.basename(f) == DEBUG_DAY]
        if not csv_files:
            print(f"DEBUG_DAY '{DEBUG_DAY}' not found in {DATA_PATH}")
            spark.stop(); sys.exit(1)
        print(f"DEBUG MODE — single day: {DEBUG_DAY}\n")

    # ---- Steps 4–11: Process each day independently ----
    all_candidates = []
    best_candidate = None
    best_day_index = None
    best_score     = 0.0

    for i, csv_file in enumerate(csv_files):
        day_name = os.path.basename(csv_file)
        print(f"[Day {i + 1}/{len(csv_files)}] {day_name}")

        df = spark.read.option("header", "true").option("inferSchema", False).csv(csv_file)
        df = rename_and_cast(df)

        # Ensure optional columns exist, then drop everything we don't need.
        # Carrying ~22 raw columns through every shuffle is wasteful.
        if "nav_status" not in df.columns:
            df = df.withColumn("nav_status", F.lit(None).cast("string"))
        if "vessel_name" not in df.columns:
            df = df.withColumn("vessel_name", F.lit("Unknown"))

        # Only keep vessel_type_code when it was present in the source CSV.
        keep_cols = ["mmsi", "lat", "lon", "timestamp", "sog", "cog", "nav_status", "vessel_name"]
        if "vessel_type_code" in df.columns:
            keep_cols.append("vessel_type_code")
        df = df.select(*keep_cols)

        # Cache A: spatial-only snapshot (no SOG filter). Used for post-event trajectory
        # queries so vessels that stopped due to a collision are still visible.
        df = apply_spatial_filters(df)
        geo_filtered_df = df.cache()

        # Cache B: moving vessels only. Materialising this also populates Cache A as a
        # side effect (geo_filtered_df is in the plan). Used for detection and pre-event
        # convergence checks.
        df = apply_mobility_filter(geo_filtered_df)
        filtered_df = df.cache()

        day_count = filtered_df.count()
        print(f"  Records in study area: {day_count:,}")

        if day_count == 0:
            print(f"  Skipping — no moving vessels in area today")
            filtered_df.unpersist()
            geo_filtered_df.unpersist()
            continue

        df = filter_gps_anomalies(filtered_df)
        raw_candidates, cached_traj_df = detect_collision(df)

        # ---- Convergence + collision classification ----
        if raw_candidates:
            print(f"  Found {len(raw_candidates)} raw collision candidates — running convergence check...")

            # Collect trajectory data for all candidate MMSIs in one Spark job rather than
            # issuing a separate query per candidate pair — reduces driver round-trips from
            # N*4 to 1 for the entire day's candidate list.
            all_mmsis = set()
            for cand in raw_candidates:
                all_mmsis.add(cand.mmsi_1)
                all_mmsis.add(cand.mmsi_2)

            # cached_traj_df is the 4× expanded multi-grid, so deduplicate on (mmsi, timestamp)
            # before building the lookup dict.
            batch_rows = (
                cached_traj_df
                .filter(F.col("mmsi").isin(list(all_mmsis)))
                .select("mmsi", "timestamp", "lat", "lon", "sog", "cog")
                .dropDuplicates(["mmsi", "timestamp"])
                .orderBy("mmsi", "timestamp")
                .collect()
            )

            # Pre-event cache: SOG-filtered rows, keyed by MMSI.
            traj_cache = defaultdict(list)
            for row in batch_rows:
                traj_cache[row.mmsi].append(row)

            # Post-event cache: from geo_filtered_df (no SOG filter) so vessels that
            # stopped completely after a collision are still visible in the post-event window.
            post_rows = (
                geo_filtered_df
                .filter(F.col("mmsi").isin(list(all_mmsis)))
                .select("mmsi", "timestamp", "lat", "lon", "sog", "cog")
                .dropDuplicates(["mmsi", "timestamp"])
                .orderBy("mmsi", "timestamp")
                .collect()
            )
            post_cache = defaultdict(list)
            for row in post_rows:
                post_cache[row.mmsi].append(row)

            confirmed = []  # list of (cand_row, score)
            for cand in raw_candidates:
                passed, score, verdict = evaluate_candidate(
                    cand.mmsi_1, cand.mmsi_2, cand.collision_time_bucket,
                    cand.pair_dist_km, traj_cache, post_cache
                )
                # In debug mode always print the verdict; outside debug only print kept pairs.
                if DEBUG_DAY or passed:
                    n1 = cand.name_1; n2 = cand.name_2
                    dist_m = cand.pair_dist_km * 1000
                    print(f"    [{n1} / {n2}] {dist_m:.0f}m — {verdict}")
                if passed:
                    confirmed.append((cand, score))

            confirmed.sort(key=lambda x: -x[1])  # highest score first

            if confirmed:
                candidate, cand_score = confirmed[0]
                if DEBUG_DAY and len(confirmed) > 1:
                    print(f"\n  Top {min(3, len(confirmed))} survivors:")
                    for c, s in confirmed[:3]:
                        print(f"    score={s:.2f}  {c.name_1}/{c.name_2}  {c.pair_dist_km*1000:.0f}m  {c.collision_time_bucket}")
            else:
                candidate, cand_score = None, 0.0
        else:
            candidate, cand_score = None, 0.0

        # Free all three caches.
        cached_traj_df.unpersist()
        filtered_df.unpersist()
        geo_filtered_df.unpersist()

        if candidate is not None:
            dist_km = candidate["pair_dist_km"]
            dist_m  = dist_km * 1000
            print(f"  Candidate (score={cand_score:.2f}): "
                  f"{candidate['name_1']} / {candidate['name_2']} — {dist_m:.2f} m")
            all_candidates.append({
                "day":         i + 1,
                "file":        day_name,
                "mmsi_1":      candidate["mmsi_1"],
                "name_1":      candidate["name_1"],
                "mmsi_2":      candidate["mmsi_2"],
                "name_2":      candidate["name_2"],
                "timestamp":   str(candidate["collision_time_bucket"]),
                "lat_1":       candidate["lat_1"],
                "lon_1":       candidate["lon_1"],
                "lat_2":       candidate["lat_2"],
                "lon_2":       candidate["lon_2"],
                "distance_km": round(dist_km, 6),
                "distance_m":  round(dist_m, 3),
                "distance_nm": round(dist_km / 1.852, 6),
                "score":       round(cand_score, 4),
            })
            # Global best: highest score wins; ties broken by shorter distance.
            if best_candidate is None or (-cand_score, dist_km) < (-best_score, best_candidate["pair_dist_km"]):
                best_candidate = candidate
                best_day_index = i
                best_score     = cand_score
        else:
            print(f"  No candidates this day")

    # ---- Save all per-day candidates ----
    if all_candidates:
        with open(CANDIDATES_PATH, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(all_candidates[0].keys()))
            writer.writeheader()
            writer.writerows(all_candidates)
        print(f"\nAll candidates saved to: {CANDIDATES_PATH}")

    # ---- Step 12: Report the global best collision ----
    if best_candidate is None:
        print("\nNo collision detected across all days in December 2021.")
        spark.stop()
        sys.exit(0)

    lat_1, lon_1 = best_candidate["lat_1"], best_candidate["lon_1"]
    lat_2, lon_2 = best_candidate["lat_2"], best_candidate["lon_2"]
    dist_km = best_candidate["pair_dist_km"]

    details = {
        "mmsi_1":        best_candidate["mmsi_1"],
        "mmsi_2":        best_candidate["mmsi_2"],
        "name_1":        best_candidate["name_1"],
        "name_2":        best_candidate["name_2"],
        "collision_ts":  best_candidate["collision_time_bucket"],
        "collision_lat": (lat_1 + lat_2) / 2.0,
        "collision_lon": (lon_1 + lon_2) / 2.0,
        "dist_km":       dist_km,
        "score":         best_score,
    }

    print("\n" + "=" * 60)
    print("COLLISION EVENT DETECTED")
    print("=" * 60)
    print(f"  Vessel 1 MMSI     : {details['mmsi_1']}")
    print(f"  Vessel 1 Name     : {details['name_1']}")
    print(f"  Vessel 2 MMSI     : {details['mmsi_2']}")
    print(f"  Vessel 2 Name     : {details['name_2']}")
    print(f"  Timestamp         : {details['collision_ts']}")
    print(f"  Latitude          : {details['collision_lat']:.6f}")
    print(f"  Longitude         : {details['collision_lon']:.6f}")
    print(f"  Distance (km)     : {dist_km:.6f}")
    print(f"  Distance (m)      : {dist_km * 1000:.2f}")
    print(f"  Distance (nm)     : {dist_km / 1.852:.6f}")
    print(f"  Score             : {best_score:.4f}")
    print("=" * 60)

    # ---- Step 13: Extract trajectories ----
    # Load raw pings for the two vessels ±10 min around the collision.
    # Uses adjacent days too in case the event falls close to midnight.
    traj_files = [csv_files[best_day_index]]
    if best_day_index > 0:
        traj_files.insert(0, csv_files[best_day_index - 1])
    if best_day_index < len(csv_files) - 1:
        traj_files.append(csv_files[best_day_index + 1])

    print(f"\n[Step 13] Loading trajectory data ({len(traj_files)} file(s))...")
    track_1, track_2 = extract_trajectories(spark, traj_files, details)

    # ---- Step 14: Folium visualisation ----
    print("\n[Step 14] Building map...")
    build_visualization(details, track_1, track_2, OUTPUT_PATH)

    spark.stop()
    print("\nPipeline complete.")


if __name__ == "__main__":
    main()
