-- Лабораторна робота №3. Варіант 8: Транспортна аналітика міста
-- Повна SQL-схема сховища даних PostgreSQL (Staging -> ODS -> DWH Star Schema -> Audit)

-- ==========================================
-- 1. STAGING ШАР (сирі дані у форматі JSONB)
-- ==========================================
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.routes_raw (
    id SERIAL PRIMARY KEY,
    raw_id VARCHAR(100),
    payload JSONB NOT NULL,
    source VARCHAR(100),
    batch_date DATE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.stops_raw (
    id SERIAL PRIMARY KEY,
    raw_id VARCHAR(100),
    payload JSONB NOT NULL,
    source VARCHAR(100),
    batch_date DATE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.vehicles_raw (
    id SERIAL PRIMARY KEY,
    raw_id VARCHAR(100),
    payload JSONB NOT NULL,
    source VARCHAR(100),
    batch_date DATE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.rides_raw (
    id SERIAL PRIMARY KEY,
    raw_id VARCHAR(100),
    payload JSONB NOT NULL,
    source VARCHAR(100),
    batch_date DATE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.tickets_raw (
    id SERIAL PRIMARY KEY,
    raw_id VARCHAR(100),
    payload JSONB NOT NULL,
    source VARCHAR(100),
    batch_date DATE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- ==========================================
-- 2. ODS ШАР (операційні нормалізовані таблиці)
-- ==========================================
CREATE SCHEMA IF NOT EXISTS ods;

CREATE TABLE IF NOT EXISTS ods.routes (
    route_id BIGINT PRIMARY KEY,
    route_code VARCHAR(32) NOT NULL,
    route_name VARCHAR(255) NOT NULL,
    transport_type VARCHAR(50) NOT NULL, -- Bus, Trolleybus, Tram, Metro
    distance_km NUMERIC(8,2) NOT NULL CHECK (distance_km > 0),
    base_fare NUMERIC(8,2) NOT NULL,
    is_active BOOLEAN DEFAULT TRUE,
    raw_source VARCHAR(100),
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ods.stops (
    stop_id BIGINT PRIMARY KEY,
    stop_name VARCHAR(255) NOT NULL,
    district VARCHAR(120),
    latitude NUMERIC(9,6),
    longitude NUMERIC(9,6),
    has_shelter BOOLEAN DEFAULT FALSE,
    raw_source VARCHAR(100),
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ods.vehicles (
    vehicle_id BIGINT PRIMARY KEY,
    fleet_number VARCHAR(50) UNIQUE NOT NULL,
    route_id BIGINT REFERENCES ods.routes(route_id),
    transport_type VARCHAR(50) NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0),
    cost_per_km NUMERIC(8,2) NOT NULL,
    manufacture_year INTEGER,
    raw_source VARCHAR(100),
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ods.rides (
    ride_id BIGINT PRIMARY KEY,
    route_id BIGINT REFERENCES ods.routes(route_id),
    vehicle_id BIGINT REFERENCES ods.vehicles(vehicle_id),
    start_stop_id BIGINT REFERENCES ods.stops(stop_id),
    end_stop_id BIGINT REFERENCES ods.stops(stop_id),
    departure_time TIMESTAMP WITH TIME ZONE NOT NULL,
    arrival_time TIMESTAMP WITH TIME ZONE NOT NULL,
    passenger_count INTEGER NOT NULL CHECK (passenger_count >= 0),
    ride_date DATE NOT NULL,
    raw_source VARCHAR(100),
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ods.tickets (
    ticket_id BIGINT PRIMARY KEY,
    ride_id BIGINT REFERENCES ods.rides(ride_id),
    route_id BIGINT REFERENCES ods.routes(route_id),
    stop_id BIGINT REFERENCES ods.stops(stop_id),
    fare_type VARCHAR(50) NOT NULL, -- standard, student, monthly_pass, contactless
    amount NUMERIC(10,2) NOT NULL CHECK (amount >= 0),
    currency VARCHAR(10) DEFAULT 'UAH',
    purchased_at TIMESTAMP WITH TIME ZONE NOT NULL,
    raw_source VARCHAR(100),
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ods_rides_date ON ods.rides(ride_date);
CREATE INDEX IF NOT EXISTS idx_ods_rides_route ON ods.rides(route_id);
CREATE INDEX IF NOT EXISTS idx_ods_tickets_ride ON ods.tickets(ride_id);

-- ==========================================
-- 3. DWH ШАР (схема "зірка" + транспортний KPI)
-- ==========================================
CREATE SCHEMA IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.dim_date (
    dim_date_key SERIAL PRIMARY KEY,
    calendar_date DATE UNIQUE NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    month INT NOT NULL,
    day INT NOT NULL,
    weekday INT NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dwh.dim_route (
    dim_route_key BIGSERIAL PRIMARY KEY,
    route_id BIGINT NOT NULL,
    route_code VARCHAR(32) NOT NULL,
    route_name VARCHAR(255) NOT NULL,
    transport_type VARCHAR(50) NOT NULL,
    distance_km NUMERIC(8,2) NOT NULL,
    base_fare NUMERIC(8,2) NOT NULL,
    effective_from TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    effective_to TIMESTAMP WITH TIME ZONE,
    is_current BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dwh.dim_stop (
    dim_stop_key BIGSERIAL PRIMARY KEY,
    stop_id BIGINT UNIQUE NOT NULL,
    stop_name VARCHAR(255) NOT NULL,
    district VARCHAR(120),
    latitude NUMERIC(9,6),
    longitude NUMERIC(9,6)
);

CREATE TABLE IF NOT EXISTS dwh.dim_vehicle (
    dim_vehicle_key BIGSERIAL PRIMARY KEY,
    vehicle_id BIGINT NOT NULL,
    fleet_number VARCHAR(50) NOT NULL,
    transport_type VARCHAR(50) NOT NULL,
    capacity INTEGER NOT NULL,
    cost_per_km NUMERIC(8,2) NOT NULL,
    effective_from TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    effective_to TIMESTAMP WITH TIME ZONE,
    is_current BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dwh.fact_rides (
    fact_ride_id BIGSERIAL PRIMARY KEY,
    ride_id BIGINT UNIQUE NOT NULL,
    dim_date_key INT REFERENCES dwh.dim_date(dim_date_key),
    dim_route_key BIGINT REFERENCES dwh.dim_route(dim_route_key),
    dim_vehicle_key BIGINT REFERENCES dwh.dim_vehicle(dim_vehicle_key),
    dim_start_stop_key BIGINT REFERENCES dwh.dim_stop(dim_stop_key),
    ride_hour INT NOT NULL CHECK (ride_hour BETWEEN 0 AND 23),
    passenger_count INTEGER NOT NULL,
    tickets_sold INTEGER NOT NULL,
    ticket_revenue NUMERIC(12,2) NOT NULL,
    operating_cost NUMERIC(12,2) NOT NULL,
    ride_duration_min NUMERIC(8,2) NOT NULL
);

-- Цільова аналітична таблиця Варіанту 8
CREATE TABLE IF NOT EXISTS dwh.transport_kpi (
    kpi_id BIGSERIAL PRIMARY KEY,
    kpi_date DATE NOT NULL,
    route_id BIGINT NOT NULL,
    route_code VARCHAR(32) NOT NULL,
    route_name VARCHAR(255) NOT NULL,
    transport_type VARCHAR(50) NOT NULL,
    total_rides INTEGER NOT NULL,
    total_passengers INTEGER NOT NULL,
    avg_passengers_per_ride NUMERIC(10,2) NOT NULL,
    total_revenue NUMERIC(14,2) NOT NULL,
    operating_cost NUMERIC(14,2) NOT NULL,
    net_profit NUMERIC(14,2) NOT NULL,
    profit_margin_pct NUMERIC(6,2) NOT NULL,
    peak_hour INT NOT NULL,
    peak_hour_label VARCHAR(20) NOT NULL,
    peak_hour_passengers INTEGER NOT NULL,
    load_factor_pct NUMERIC(6,2) NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    CONSTRAINT uq_transport_kpi_route_date UNIQUE (kpi_date, route_id)
);

-- ==========================================
-- 4. AUDIT ШАР (контроль якості та журнал ETL)
-- ==========================================
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.etl_runs (
    run_id BIGSERIAL PRIMARY KEY,
    job_name VARCHAR(200) NOT NULL,
    batch_date DATE,
    run_started TIMESTAMP WITH TIME ZONE NOT NULL,
    run_finished TIMESTAMP WITH TIME ZONE,
    status VARCHAR(50) NOT NULL,
    rows_read BIGINT DEFAULT 0,
    rows_processed BIGINT DEFAULT 0,
    duplicates_removed BIGINT DEFAULT 0,
    errors_count BIGINT DEFAULT 0,
    log_text TEXT
);
