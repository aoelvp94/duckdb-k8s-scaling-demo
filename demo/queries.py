"""SQL for the map pods.

``light`` is one grouped scan. ``heavy`` joins a vendor dimension, aggregates
several groupings, computes percentiles, and ranks hours with a window.
Percentiles and the hour rank are local to the pod's partition slice. The
reduce step only sums the additive measures (trips, fares, tips, distance,
total), which stay exact across pods.
"""

from __future__ import annotations


def light_sql(table: str, where: str) -> str:
    return f"""
        SELECT
            payment_type::INTEGER AS payment_type,
            count(*)::BIGINT AS trips,
            sum(fare_amount)::DOUBLE AS fare_sum,
            sum(tip_amount)::DOUBLE AS tip_sum,
            sum(trip_distance)::DOUBLE AS distance_sum,
            sum(total_amount)::DOUBLE AS total_sum
        FROM {table}
        WHERE trip_date IN ({where})
        GROUP BY payment_type
        ORDER BY payment_type
    """


def heavy_sql(trips: str, vendors: str, where: str) -> str:
    return f"""
        WITH sliced AS (
            SELECT
                t.vendor_id,
                v.vendor_name,
                t.payment_type,
                t.trip_date,
                t.pickup_at,
                t.fare_amount,
                t.tip_amount,
                t.trip_distance,
                t.total_amount
            FROM {trips} AS t
            JOIN {vendors} AS v ON t.vendor_id = v.vendor_id
            WHERE t.trip_date IN ({where})
        ),
        by_vendor_payment AS (
            SELECT
                vendor_id,
                vendor_name,
                payment_type,
                trip_date,
                count(*)::BIGINT AS trips,
                sum(fare_amount)::DOUBLE AS fare_sum,
                sum(tip_amount)::DOUBLE AS tip_sum,
                sum(trip_distance)::DOUBLE AS distance_sum,
                sum(total_amount)::DOUBLE AS total_sum,
                avg(fare_amount)::DOUBLE AS fare_avg,
                quantile_cont(fare_amount, 0.5) AS fare_p50,
                quantile_cont(fare_amount, 0.95) AS fare_p95,
                quantile_cont(trip_distance, 0.9) AS distance_p90
            FROM sliced
            GROUP BY vendor_id, vendor_name, payment_type, trip_date
        ),
        by_hour AS (
            SELECT
                vendor_id,
                payment_type,
                date_trunc('hour', pickup_at) AS pickup_hour,
                count(*)::BIGINT AS hour_trips,
                sum(fare_amount)::DOUBLE AS hour_fare
            FROM sliced
            GROUP BY vendor_id, payment_type, date_trunc('hour', pickup_at)
        ),
        ranked AS (
            SELECT
                vendor_id,
                payment_type,
                pickup_hour,
                hour_trips,
                hour_fare,
                sum(hour_trips) OVER (
                    PARTITION BY vendor_id, payment_type
                ) AS vendor_payment_trips,
                row_number() OVER (
                    PARTITION BY vendor_id, payment_type
                    ORDER BY hour_fare DESC, pickup_hour
                ) AS hour_rank
            FROM by_hour
        )
        SELECT
            g.payment_type::INTEGER AS payment_type,
            g.vendor_id::INTEGER AS vendor_id,
            g.trips,
            g.fare_sum,
            g.tip_sum,
            g.distance_sum,
            g.total_sum,
            g.fare_avg,
            g.fare_p50,
            g.fare_p95,
            g.distance_p90,
            r.hour_rank,
            r.hour_fare AS top_hour_fare,
            r.vendor_payment_trips
        FROM by_vendor_payment AS g
        JOIN ranked AS r
          ON g.vendor_id = r.vendor_id
         AND g.payment_type = r.payment_type
         AND r.hour_rank = 1
        ORDER BY g.payment_type, g.vendor_id, g.trip_date
    """
