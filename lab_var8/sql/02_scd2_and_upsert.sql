-- Транзакційний Upsert ODS та реалізація SCD Type 2 для DWH (PostgreSQL)

BEGIN;

-- 1. Upsert маршрутів із тимчасової таблиці ods.routes_tmp
INSERT INTO ods.routes (
    route_id, route_code, route_name, transport_type,
    distance_km, base_fare, is_active, raw_source, last_updated
)
SELECT
    route_id, route_code, route_name, transport_type,
    distance_km, base_fare, is_active, raw_source, NOW()
FROM ods.routes_tmp
ON CONFLICT (route_id) DO UPDATE
SET route_code = EXCLUDED.route_code,
    route_name = EXCLUDED.route_name,
    transport_type = EXCLUDED.transport_type,
    distance_km = EXCLUDED.distance_km,
    base_fare = EXCLUDED.base_fare,
    is_active = EXCLUDED.is_active,
    raw_source = EXCLUDED.raw_source,
    last_updated = NOW();

-- 2. SCD Type 2 для dwh.dim_route (відстеження змін тарифів або дистанції маршруту)
UPDATE dwh.dim_route d
SET is_current = FALSE,
    effective_to = NOW()
FROM ods.routes r
WHERE d.route_id = r.route_id
  AND d.is_current = TRUE
  AND (
      d.route_name IS DISTINCT FROM r.route_name OR
      d.transport_type IS DISTINCT FROM r.transport_type OR
      d.distance_km IS DISTINCT FROM r.distance_km OR
      d.base_fare IS DISTINCT FROM r.base_fare
  );

INSERT INTO dwh.dim_route (
    route_id, route_code, route_name, transport_type,
    distance_km, base_fare, effective_from, is_current
)
SELECT
    r.route_id, r.route_code, r.route_name, r.transport_type,
    r.distance_km, r.base_fare, NOW(), TRUE
FROM ods.routes r
LEFT JOIN dwh.dim_route d
    ON d.route_id = r.route_id AND d.is_current = TRUE
WHERE d.route_id IS NULL;

-- 3. SCD Type 2 для dwh.dim_vehicle
UPDATE dwh.dim_vehicle d
SET is_current = FALSE,
    effective_to = NOW()
FROM ods.vehicles v
WHERE d.vehicle_id = v.vehicle_id
  AND d.is_current = TRUE
  AND (
      d.transport_type IS DISTINCT FROM v.transport_type OR
      d.capacity IS DISTINCT FROM v.capacity OR
      d.cost_per_km IS DISTINCT FROM v.cost_per_km
  );

INSERT INTO dwh.dim_vehicle (
    vehicle_id, fleet_number, transport_type, capacity,
    cost_per_km, effective_from, is_current
)
SELECT
    v.vehicle_id, v.fleet_number, v.transport_type, v.capacity,
    v.cost_per_km, NOW(), TRUE
FROM ods.vehicles v
LEFT JOIN dwh.dim_vehicle d
    ON d.vehicle_id = v.vehicle_id AND d.is_current = TRUE
WHERE d.vehicle_id IS NULL;

-- 4. Атомарне оновлення аналітичної таблиці dwh.transport_kpi
INSERT INTO dwh.transport_kpi (
    kpi_date, route_id, route_code, route_name, transport_type,
    total_rides, total_passengers, avg_passengers_per_ride,
    total_revenue, operating_cost, net_profit, profit_margin_pct,
    peak_hour, peak_hour_label, peak_hour_passengers, load_factor_pct, updated_at
)
SELECT
    kpi_date, route_id, route_code, route_name, transport_type,
    total_rides, total_passengers, avg_passengers_per_ride,
    total_revenue, operating_cost, net_profit, profit_margin_pct,
    peak_hour, peak_hour_label, peak_hour_passengers, load_factor_pct, NOW()
FROM dwh.transport_kpi_tmp
ON CONFLICT (kpi_date, route_id) DO UPDATE
SET route_code = EXCLUDED.route_code,
    route_name = EXCLUDED.route_name,
    transport_type = EXCLUDED.transport_type,
    total_rides = EXCLUDED.total_rides,
    total_passengers = EXCLUDED.total_passengers,
    avg_passengers_per_ride = EXCLUDED.avg_passengers_per_ride,
    total_revenue = EXCLUDED.total_revenue,
    operating_cost = EXCLUDED.operating_cost,
    net_profit = EXCLUDED.net_profit,
    profit_margin_pct = EXCLUDED.profit_margin_pct,
    peak_hour = EXCLUDED.peak_hour,
    peak_hour_label = EXCLUDED.peak_hour_label,
    peak_hour_passengers = EXCLUDED.peak_hour_passengers,
    load_factor_pct = EXCLUDED.load_factor_pct,
    updated_at = NOW();

COMMIT;
