export interface StagingRecord {
  id: number;
  raw_id: string;
  payload: Record<string, unknown>;
  source: string;
  batch_date: string;
  ingested_at: string;
}

export interface OdsRoute {
  route_id: number;
  route_code: string;
  route_name: string;
  transport_type: 'Metro' | 'Tram' | 'Trolleybus' | 'Bus';
  distance_km: number;
  base_fare: number;
  is_active: boolean;
}

export interface OdsStop {
  stop_id: number;
  stop_name: string;
  district: string;
  latitude: number;
  longitude: number;
  has_shelter: boolean;
}

export interface OdsVehicle {
  vehicle_id: number;
  fleet_number: string;
  route_id: number;
  transport_type: 'Metro' | 'Tram' | 'Trolleybus' | 'Bus';
  capacity: number;
  cost_per_km: number;
  manufacture_year: number;
}

export interface OdsRide {
  ride_id: number;
  route_id: number;
  vehicle_id: number;
  start_stop_id: number;
  end_stop_id: number;
  departure_time: string;
  arrival_time: string;
  passenger_count: number;
  ride_date: string;
}

export interface OdsTicket {
  ticket_id: number;
  ride_id: number;
  route_id: number;
  stop_id: number;
  fare_type: string;
  amount: number;
  currency: string;
  purchased_at: string;
}

export interface TransportKpiRow {
  kpi_date: string;
  route_id: number;
  route_code: string;
  route_name: string;
  transport_type: 'Metro' | 'Tram' | 'Trolleybus' | 'Bus';
  total_rides: number;
  total_passengers: number;
  avg_passengers_per_ride: number;
  total_revenue: number;
  operating_cost: number;
  net_profit: number;
  profit_margin_pct: number;
  peak_hour: number;
  peak_hour_label: string;
  peak_hour_passengers: number;
  load_factor_pct: number;
}

export interface HourlyLoadPoint {
  kpi_date: string;
  route_id: number;
  route_code: string;
  hour: number;
  hour_label: string;
  passengers: number;
  rides: number;
}

export interface AuditRunRecord {
  run_id: number;
  job_name: string;
  batch_date: string;
  run_started: string;
  run_finished: string;
  status: 'SUCCESS' | 'FAILED';
  rows_read: number;
  rows_processed: number;
  duplicates_removed: number;
  errors_count: number;
  log_text: string;
}

export interface WarehouseState {
  batchDates: string[];
  stagingSamples: {
    routes_raw: StagingRecord[];
    stops_raw: StagingRecord[];
    vehicles_raw: StagingRecord[];
    rides_raw: StagingRecord[];
    tickets_raw: StagingRecord[];
  };
  stagingCounts: Record<string, number>;
  ods: {
    routes: OdsRoute[];
    stops: OdsStop[];
    vehicles: OdsVehicle[];
    rides: OdsRide[];
    tickets: OdsTicket[];
  };
  dwhCounts: {
    dim_date: number;
    dim_route: number;
    dim_stop: number;
    dim_vehicle: number;
    fact_rides: number;
    transport_kpi: number;
  };
  transportKpi: TransportKpiRow[];
  hourlyLoad: HourlyLoadPoint[];
  auditRuns: AuditRunRecord[];
}

export interface LabFileItem {
  path: string;
  name: string;
  category: string;
  language: string;
  content: string;
}
