"""Role 2 - PySpark transformation and Supabase warehouse loader.

Designed for Google Colab / PySpark 3.4+ and Supabase PostgreSQL.
Secrets are supplied at runtime; do not hard-code credentials in this file.
"""
from __future__ import annotations

import json
import math
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Explicit, conservative geography parsing.
# Country is populated only where the trailing place text matches a known
# country/jurisdiction. Region is populated only for recognized US states / PR
# or explicitly named oceanic/geographic regions. No geocoding or guessing.
# ---------------------------------------------------------------------------
US_REGION_SUFFIXES = {
    "AK": "Alaska",
    "Alaska": "Alaska",
    "CA": "California",
    "California": "California",
    "IL": "Illinois",
    "Illinois": "Illinois",
    "OR": "Oregon",
    "Oregon": "Oregon",
    "NV": "Nevada",
    "Nevada": "Nevada",
    "NM": "New Mexico",
    "New Mexico": "New Mexico",
    "TX": "Texas",
    "Texas": "Texas",
    "AZ": "Arizona",
    "Arizona": "Arizona",
    "HI": "Hawaii",
    "Hawaii": "Hawaii",
    "Puerto Rico": "Puerto Rico",
}
KNOWN_COUNTRIES = {
    "Argentina", "Canada", "Chile", "Cuba", "Dominican Republic",
    "Indonesia", "Iran", "Nicaragua", "Papua New Guinea", "Tonga", "Turkey",
}
OCEANIC_REGIONS = {
    "south sandwich islands region",
    "southwest indian ridge",
    "northern mid-atlantic ridge",
    "southern mid-atlantic ridge",
    "banda sea",
}


def parse_geography(place: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """Return (country, region) using only explicit, documented place suffixes."""
    if not place or not isinstance(place, str):
        return None, None
    text = place.strip()
    lower = text.casefold()

    if lower in OCEANIC_REGIONS:
        return None, text

    # The last comma-separated component is used only when it exactly matches
    # a known state/jurisdiction or a known country name.
    suffix = text.rsplit(",", 1)[-1].strip()
    suffix_key = suffix.casefold()

    for token, region_name in US_REGION_SUFFIXES.items():
        if suffix_key == token.casefold():
            # Puerto Rico is treated as a US territory; retain it as the region.
            return "United States", region_name

    for country in KNOWN_COUNTRIES:
        if suffix_key == country.casefold():
            return country, None

    return None, None


def _safe_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _safe_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    try:
        # Avoid converting 1.5 to 1 silently.
        result_float = float(value)
        if not math.isfinite(result_float) or not result_float.is_integer():
            return None
        return int(result_float)
    except (TypeError, ValueError):
        return None


def load_normalized_json(input_path: str) -> Dict[str, Any]:
    """Load the supplied normalized USGS JSON and validate its envelope."""
    with open(input_path, "r", encoding="utf-8") as f:
        payload = json.load(f)
    if not isinstance(payload, dict) or not isinstance(payload.get("records"), list):
        raise ValueError("Input must be a JSON object containing a 'records' array.")
    metadata = payload.get("metadata") or {}
    required = ("window_start_utc", "window_end_utc")
    missing = [key for key in required if not metadata.get(key)]
    if missing:
        raise ValueError(f"Missing required metadata: {', '.join(missing)}")
    return payload


def _normalise_for_spark(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Normalize Python values before constructing the explicitly typed Spark DF."""
    prepared = []
    for index, item in enumerate(records):
        raw = item.get("raw_payload")
        tsunami_raw = item.get("tsunami")
        tsunami_value = _safe_int(tsunami_raw)
        # Preserve invalid values as NULL so the validation layer can quarantine.
        if isinstance(tsunami_raw, bool):
            tsunami_value = int(tsunami_raw)
        prepared.append({
            "_input_order": index,
            "id": None if item.get("id") is None else str(item.get("id")),
            "magnitude": _safe_float(item.get("magnitude")),
            "place": None if item.get("place") is None else str(item.get("place")),
            "event_time": None if item.get("event_time") is None else str(item.get("event_time")),
            "longitude": _safe_float(item.get("longitude")),
            "latitude": _safe_float(item.get("latitude")),
            "depth_km": _safe_float(item.get("depth_km")),
            "magnitude_type": None if item.get("magnitude_type") is None else str(item.get("magnitude_type")),
            "alert": None if item.get("alert") is None else str(item.get("alert")),
            "tsunami": tsunami_value,
            "significance": _safe_int(item.get("significance")),
            "event_type": None if item.get("event_type") is None else str(item.get("event_type")),
            "raw_payload": json.dumps(raw, ensure_ascii=False) if raw is not None else None,
        })
    return prepared


def create_spark_session(app_name: str = "Role2EarthquakeWarehouse"):
    """Create Spark with UTC session timezone for deterministic time derivation."""
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def transform_file(input_path: str, spark=None, run_id: Optional[str] = None) -> Dict[str, Any]:
    """Build validated/enriched fact rows and quarantine rows using PySpark."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from pyspark.sql.window import Window

    payload = load_normalized_json(input_path)
    metadata = payload["metadata"]
    records = payload["records"]
    if spark is None:
        spark = create_spark_session()

    run_id = run_id or str(uuid.uuid4())
    window_start = metadata["window_start_utc"]
    window_end = metadata["window_end_utc"]

    schema = T.StructType([
        T.StructField("_input_order", T.LongType(), False),
        T.StructField("id", T.StringType(), True),
        T.StructField("magnitude", T.DoubleType(), True),
        T.StructField("place", T.StringType(), True),
        T.StructField("event_time", T.StringType(), True),
        T.StructField("longitude", T.DoubleType(), True),
        T.StructField("latitude", T.DoubleType(), True),
        T.StructField("depth_km", T.DoubleType(), True),
        T.StructField("magnitude_type", T.StringType(), True),
        T.StructField("alert", T.StringType(), True),
        T.StructField("tsunami", T.IntegerType(), True),
        T.StructField("significance", T.IntegerType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("raw_payload", T.StringType(), True),
    ])
    raw_df = spark.createDataFrame(_normalise_for_spark(records), schema=schema)
    parsed = (
        raw_df
        .withColumn("event_ts", F.to_timestamp(F.col("event_time")))
        .withColumn("_start_ts", F.to_timestamp(F.lit(window_start)))
        .withColumn("_end_ts", F.to_timestamp(F.lit(window_end)))
    )

    # The contract lists seven standard rejection codes. MISSING_MAGNITUDE and
    # INVALID_TSUNAMI_FLAG are explicit extensions because magnitude is required
    # and tsunami must be 0/1, while the contract has no named codes for these.
    reasons = F.filter(F.array(
        F.when(F.col("id").isNull() | (F.length(F.trim(F.col("id"))) == 0), F.lit("MISSING_EVENT_ID")),
        F.when(F.col("magnitude").isNull(), F.lit("MISSING_MAGNITUDE")),
        F.when(F.col("magnitude") < 0, F.lit("NEGATIVE_MAGNITUDE")),
        F.when(F.col("latitude").isNull() | (F.col("latitude") < -90) | (F.col("latitude") > 90), F.lit("INVALID_LATITUDE")),
        F.when(F.col("longitude").isNull() | (F.col("longitude") < -180) | (F.col("longitude") > 180), F.lit("INVALID_LONGITUDE")),
        F.when(F.col("depth_km") < 0, F.lit("NEGATIVE_DEPTH")),
        F.when(F.col("event_ts").isNull(), F.lit("INVALID_EVENT_TIMESTAMP")),
        F.when(
            F.col("event_ts").isNotNull() &
            ((F.col("event_ts") < F.col("_start_ts")) | (F.col("event_ts") >= F.col("_end_ts"))),
            F.lit("OUTSIDE_UTC_WINDOW")
        ),
        F.when(F.col("tsunami").isNull() | (~F.col("tsunami").isin(0, 1)), F.lit("INVALID_TSUNAMI_FLAG")),
    ), lambda x: x.isNotNull())

    checked = parsed.withColumn("rejection_reasons", reasons)
    rejected = checked.filter(F.size(F.col("rejection_reasons")) > 0)
    accepted = checked.filter(F.size(F.col("rejection_reasons")) == 0)
    valid_before_dedupe_count = accepted.count()

    # Deduplicate within this batch deterministically. If an ID appears more than
    # once, retain the source record with the latest USGS properties.updated value;
    # use input order as a deterministic tie-breaker.
    accepted = accepted.withColumn(
        "_source_updated_ms",
        F.get_json_object(F.col("raw_payload"), "$.properties.updated").cast("long")
    )
    dedupe_window = Window.partitionBy("id").orderBy(
        F.col("_source_updated_ms").desc_nulls_last(),
        F.col("_input_order").desc()
    )
    accepted = (
        accepted.withColumn("_row_num", F.row_number().over(dedupe_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num", "_source_updated_ms")
    )

    geo_schema = T.StructType([
        T.StructField("country", T.StringType(), True),
        T.StructField("region", T.StringType(), True),
    ])
    geo_udf = F.udf(parse_geography, geo_schema)

    clean_df = (
        accepted
        .withColumn("geo", geo_udf(F.col("place")))
        .withColumn("country", F.col("geo.country"))
        .withColumn("region", F.col("geo.region"))
        .withColumn(
            "magnitude_category",
            F.when(F.col("magnitude") < 3.0, F.lit("Minor"))
             .when(F.col("magnitude") < 4.0, F.lit("Light"))
             .when(F.col("magnitude") < 5.0, F.lit("Moderate"))
             .otherwise(F.lit("Strong"))
        )
        .withColumn(
            "depth_category",
            F.when(F.col("depth_km").isNull(), F.lit("Unknown"))
             .when(F.col("depth_km") < 70.0, F.lit("Shallow"))
             .when(F.col("depth_km") <= 300.0, F.lit("Intermediate"))
             .otherwise(F.lit("Deep"))
        )
        .withColumn("utc_date", F.to_date(F.col("event_ts")))
        .withColumn("utc_hour", F.hour(F.col("event_ts")).cast("smallint"))
        # Spark dayofweek: Sunday=1 ... Saturday=7. Convert to ISO Monday=1 ... Sunday=7.
        .withColumn("day_of_week", (F.pmod(F.dayofweek(F.col("event_ts")) + F.lit(5), F.lit(7)) + F.lit(1)).cast("smallint"))
        .withColumn("tsunami", F.col("tsunami").cast("smallint"))
        .withColumn("last_seen_run_id", F.lit(run_id))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("updated_at", F.current_timestamp())
        .select(
            "id", "magnitude", "place", F.col("event_ts").alias("event_time"),
            "longitude", "latitude", "depth_km", "magnitude_type", "alert",
            "tsunami", "significance", "event_type", "magnitude_category",
            "depth_category", "country", "region", "utc_date", "utc_hour",
            "day_of_week", "last_seen_run_id", "ingested_at", "updated_at"
        )
    )

    quarantine_df = rejected.select(
        F.lit(run_id).alias("run_id"),
        F.col("id").alias("source_event_id"),
        F.col("rejection_reasons"),
        F.col("raw_payload"),
        F.current_timestamp().alias("rejected_at")
    )

    raw_count = raw_df.count()
    rejected_count = quarantine_df.count()
    clean_count = clean_df.count()
    duplicate_valid_count = valid_before_dedupe_count - clean_count

    return {
        "spark": spark,
        "run_id": run_id,
        "metadata": metadata,
        "window_start_utc": window_start,
        "window_end_utc": window_end,
        "raw_df": raw_df,
        "clean_df": clean_df,
        "quarantine_df": quarantine_df,
        "raw_count": raw_count,
        "clean_count": clean_count,
        "rejected_count": rejected_count,
        "duplicate_valid_count": duplicate_valid_count,
    }


# ---------------------------------------------------------------------------
# PostgreSQL / Supabase persistence
# ---------------------------------------------------------------------------
CLEAN_COLUMNS = [
    "id", "magnitude", "place", "event_time", "longitude", "latitude",
    "depth_km", "magnitude_type", "alert", "tsunami", "significance",
    "event_type", "magnitude_category", "depth_category", "country", "region",
    "utc_date", "utc_hour", "day_of_week", "last_seen_run_id", "ingested_at", "updated_at",
]


def _write_clean_partition(rows: Iterable[Any], db_url: str) -> None:
    import psycopg2
    from psycopg2.extras import execute_values

    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as tz_cur:
            tz_cur.execute("SET TIME ZONE 'UTC'")
        sql = """
            INSERT INTO public.earthquakes_clean (
                id, magnitude, place, event_time, longitude, latitude, depth_km,
                magnitude_type, alert, tsunami, significance, event_type,
                magnitude_category, depth_category, country, region, utc_date,
                utc_hour, day_of_week, last_seen_run_id, ingested_at, updated_at
            ) VALUES %s
            ON CONFLICT (id) DO UPDATE SET
                magnitude = EXCLUDED.magnitude,
                place = EXCLUDED.place,
                event_time = EXCLUDED.event_time,
                longitude = EXCLUDED.longitude,
                latitude = EXCLUDED.latitude,
                depth_km = EXCLUDED.depth_km,
                magnitude_type = EXCLUDED.magnitude_type,
                alert = EXCLUDED.alert,
                tsunami = EXCLUDED.tsunami,
                significance = EXCLUDED.significance,
                event_type = EXCLUDED.event_type,
                magnitude_category = EXCLUDED.magnitude_category,
                depth_category = EXCLUDED.depth_category,
                country = EXCLUDED.country,
                region = EXCLUDED.region,
                utc_date = EXCLUDED.utc_date,
                utc_hour = EXCLUDED.utc_hour,
                day_of_week = EXCLUDED.day_of_week,
                last_seen_run_id = EXCLUDED.last_seen_run_id,
                updated_at = NOW()
            """
        batch = []
        with conn.cursor() as cur:
            for row in rows:
                batch.append(tuple(row[c] for c in CLEAN_COLUMNS))
                if len(batch) >= 1000:
                    execute_values(cur, sql, batch, page_size=1000)
                    conn.commit()
                    batch.clear()
            if batch:
                execute_values(cur, sql, batch, page_size=1000)
                conn.commit()
    finally:
        conn.close()


def _write_quarantine_partition(rows: Iterable[Any], db_url: str) -> None:
    import psycopg2
    from psycopg2.extras import execute_values

    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as tz_cur:
            tz_cur.execute("SET TIME ZONE 'UTC'")
        sql = """
            INSERT INTO public.earthquakes_quarantine
                (run_id, source_event_id, rejection_reasons, raw_payload, rejected_at)
            VALUES %s
            """
        batch = []
        with conn.cursor() as cur:
            for row in rows:
                payload = row["raw_payload"]
                batch.append((
                    row["run_id"], row["source_event_id"], list(row["rejection_reasons"]),
                    payload, row["rejected_at"]
                ))
                if len(batch) >= 1000:
                    execute_values(cur, sql, batch, template="(%s,%s,%s,%s::jsonb,%s)", page_size=1000)
                    conn.commit()
                    batch.clear()
            if batch:
                execute_values(cur, sql, batch, template="(%s,%s,%s,%s::jsonb,%s)", page_size=1000)
                conn.commit()
    finally:
        conn.close()


def _start_audit(db_url: str, result: Dict[str, Any]) -> None:
    import psycopg2
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO public.pipeline_audit
                    (run_id, window_start_utc, window_end_utc, raw_count,
                     clean_count, rejected_count, status, started_at)
                VALUES (%s, %s, %s, %s, 0, 0, 'RUNNING', NOW())
            """, (
                result["run_id"], result["window_start_utc"],
                result["window_end_utc"], result["raw_count"]
            ))
        conn.commit()
    finally:
        conn.close()


def _refresh_summaries(db_url: str) -> None:
    """Full refresh from the complete current fact table in one transaction."""
    import psycopg2
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM public.earthquakes_summary")
            cur.execute("""
                INSERT INTO public.earthquakes_summary
                    (magnitude_category, total_events, average_magnitude,
                     maximum_magnitude, average_depth_km, generated_at)
                SELECT magnitude_category, COUNT(*)::bigint, AVG(magnitude),
                       MAX(magnitude), AVG(depth_km), NOW()
                FROM public.earthquakes_clean
                GROUP BY magnitude_category
            """)

            cur.execute("DELETE FROM public.earthquakes_depth_summary")
            cur.execute("""
                INSERT INTO public.earthquakes_depth_summary
                    (depth_category, total_events, average_magnitude, generated_at)
                SELECT depth_category, COUNT(*)::bigint, AVG(magnitude), NOW()
                FROM public.earthquakes_clean
                GROUP BY depth_category
            """)

            cur.execute("DELETE FROM public.earthquakes_time_summary")
            cur.execute("""
                INSERT INTO public.earthquakes_time_summary
                    (utc_date, utc_hour, total_events, average_magnitude,
                     maximum_magnitude, generated_at)
                SELECT utc_date, utc_hour, COUNT(*)::bigint, AVG(magnitude),
                       MAX(magnitude), NOW()
                FROM public.earthquakes_clean
                GROUP BY utc_date, utc_hour
            """)

            cur.execute("DELETE FROM public.earthquakes_geography_summary")
            cur.execute("""
                INSERT INTO public.earthquakes_geography_summary
                    (country, region, total_events, average_magnitude,
                     maximum_magnitude, generated_at)
                SELECT COALESCE(country, 'Unknown'), COALESCE(region, 'Unknown'),
                       COUNT(*)::bigint, AVG(magnitude), MAX(magnitude), NOW()
                FROM public.earthquakes_clean
                GROUP BY COALESCE(country, 'Unknown'), COALESCE(region, 'Unknown')
            """)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _finish_audit(db_url: str, run_id: str, clean_count: int,
                  rejected_count: int, duration_sec: float,
                  status: str = "SUCCESS", error_message: Optional[str] = None) -> None:
    import psycopg2
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE public.pipeline_audit
                SET clean_count = %s,
                    rejected_count = %s,
                    execution_duration_sec = %s,
                    status = %s,
                    finished_at = NOW(),
                    error_message = %s
                WHERE run_id = %s
            """, (clean_count, rejected_count, duration_sec, status, error_message, run_id))
        conn.commit()
    finally:
        conn.close()


def write_to_supabase(result: Dict[str, Any], db_url: str) -> Dict[str, Any]:
    """Persist facts/quarantine, refresh full summaries and close the audit row."""
    import time
    started = time.perf_counter()
    audit_started = False
    try:
        _start_audit(db_url, result)  # RUNNING row exists before warehouse writes.
        audit_started = True
        result["clean_df"].foreachPartition(lambda rows: _write_clean_partition(rows, db_url))
        result["quarantine_df"].foreachPartition(lambda rows: _write_quarantine_partition(rows, db_url))
        _refresh_summaries(db_url)
        duration = time.perf_counter() - started
        _finish_audit(
            db_url, result["run_id"], result["clean_count"],
            result["rejected_count"], duration, "SUCCESS", None
        )
        return {
            "run_id": result["run_id"],
            "status": "SUCCESS",
            "raw_count": result["raw_count"],
            "clean_count": result["clean_count"],
            "rejected_count": result["rejected_count"],
            "duplicate_valid_count": result["duplicate_valid_count"],
            "execution_duration_sec": round(duration, 3),
        }
    except Exception as exc:
        if audit_started:
            try:
                duration = time.perf_counter() - started
                _finish_audit(
                    db_url, result["run_id"], result["clean_count"],
                    result["rejected_count"], duration, "FAILED", str(exc)[:4000]
                )
            except Exception:
                # Preserve the original exception; database/audit failure is visible
                # from the raised exception and must be repaired manually if needed.
                pass
        raise


def export_dry_run(result: Dict[str, Any], output_dir: str = "/content/role2_output") -> None:
    """Export CSV evidence without connecting to Supabase (small/medium batches)."""
    import os
    os.makedirs(output_dir, exist_ok=True)
    result["clean_df"].coalesce(1).write.mode("overwrite").option("header", True).csv(
        os.path.join(output_dir, "earthquakes_clean")
    )
    result["quarantine_df"].coalesce(1).write.mode("overwrite").option("header", True).csv(
        os.path.join(output_dir, "earthquakes_quarantine")
    )
