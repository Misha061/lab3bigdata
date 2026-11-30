import fs from 'fs';
import path from 'path';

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

function parseCsvLine(line: string): string[] {
  const result: string[] = [];
  let current = '';
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (ch === '"') {
      inQuotes = !inQuotes;
    } else if (ch === ',' && !inQuotes) {
      result.push(current);
      current = '';
    } else {
      current += ch;
    }
  }
  result.push(current);
  return result;
}

function readCsv(filePath: string): Record<string, string>[] {
  const raw = fs.readFileSync(filePath, 'utf-8').trim();
  const lines = raw.split(/\r?\n/);
  if (lines.length < 2) return [];
  const headers = parseCsvLine(lines[0]).map((h) => h.trim());
  const rows: Record<string, string>[] = [];
  for (let i = 1; i < lines.length; i++) {
    if (!lines[i].trim()) continue;
    const cols = parseCsvLine(lines[i]);
    const obj: Record<string, string> = {};
    headers.forEach((h, idx) => {
      obj[h] = (cols[idx] ?? '').trim();
    });
    rows.push(obj);
  }
  return rows;
}

function normalizeTransportType(val: string): 'Metro' | 'Tram' | 'Trolleybus' | 'Bus' {
  const cleaned = val.trim().toLowerCase();
  if (cleaned === 'metro' || cleaned === 'метро') return 'Metro';
  if (cleaned === 'tram' || cleaned === 'трамвай') return 'Tram';
  if (cleaned === 'trolleybus' || cleaned === 'тролейбус') return 'Trolleybus';
  return 'Bus';
}

function normalizeTimestamp(rawVal: string): string | null {
  const v = rawVal.trim();
  // Format 1: yyyy-MM-dd HH:mm:ss
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(v)) {
    return v;
  }
  // Format 2: dd.MM.yyyy HH:mm
  const match = /^(\d{2})\.(\d{2})\.(\d{4}) (\d{2}):(\d{2})$/.exec(v);
  if (match) {
    const [, dd, mm, yyyy, hh, min] = match;
    return `${yyyy}-${mm}-${dd} ${hh}:${min}:00`;
  }
  return null;
}

function extractHour(ts: string): number {
  const m = /\s(\d{2}):\d{2}:\d{2}$/.exec(ts);
  return m ? Number(m[1]) : 0;
}

export class TransportWarehouseEngine {
  private state: WarehouseState;
  private rawDir: string;

  constructor(rawDir: string) {
    this.rawDir = rawDir;
    this.state = this.createEmptyState();
    this.loadInitialBatchFromDisk('2026-11-29');
  }

  private createEmptyState(): WarehouseState {
    return {
      batchDates: [],
      stagingSamples: {
        routes_raw: [],
        stops_raw: [],
        vehicles_raw: [],
        rides_raw: [],
        tickets_raw: [],
      },
      stagingCounts: {
        routes_raw: 0,
        stops_raw: 0,
        vehicles_raw: 0,
        rides_raw: 0,
        tickets_raw: 0,
      },
      ods: {
        routes: [],
        stops: [],
        vehicles: [],
        rides: [],
        tickets: [],
      },
      dwhCounts: {
        dim_date: 0,
        dim_route: 0,
        dim_stop: 0,
        dim_vehicle: 0,
        fact_rides: 0,
        transport_kpi: 0,
      },
      transportKpi: [],
      hourlyLoad: [],
      auditRuns: [],
    };
  }

  public reset(): WarehouseState {
    this.state = this.createEmptyState();
    this.loadInitialBatchFromDisk('2026-11-29');
    return this.getState();
  }

  public getState(): WarehouseState {
    return this.state;
  }

  private loadInitialBatchFromDisk(batchDate: string): void {
    const routesRaw = readCsv(path.join(this.rawDir, 'routes.csv'));
    const stopsRaw = JSON.parse(fs.readFileSync(path.join(this.rawDir, 'stops.json'), 'utf-8')) as Record<string, unknown>[];
    const vehiclesRaw = readCsv(path.join(this.rawDir, 'vehicles.csv'));
    const ridesRaw = JSON.parse(fs.readFileSync(path.join(this.rawDir, 'rides.json'), 'utf-8')) as Record<string, unknown>[];
    const ticketsRaw = readCsv(path.join(this.rawDir, 'tickets.csv'));

    this.executeBatchPipeline(batchDate, {
      routesRaw,
      stopsRaw,
      vehiclesRaw,
      ridesRaw,
      ticketsRaw,
    });
  }

  public runSimulatedIncrementalBatch(batchDate: string, demandMultiplier = 1.0, injectDirtyRows = true): WarehouseState {
    const existingRoutes = this.state.ods.routes;
    const existingStops = this.state.ods.stops;
    const existingVehicles = this.state.ods.vehicles;

    const baseRidesCount = this.state.ods.rides.length;
    const baseTicketsCount = this.state.ods.tickets.length;
    let nextRideId = 20000 + baseRidesCount + 1;
    let nextTicketId = 70000 + baseTicketsCount + 1;

    const ridesRaw: Record<string, unknown>[] = [];
    const ticketsRaw: Record<string, unknown>[] = [];

    // Deterministic pseudo-random based on date string
    let seed = batchDate.split('').reduce((acc, ch) => acc + ch.charCodeAt(0), 0);
    const rand = () => {
      seed = (seed * 1664525 + 1013904223) % 4294967296;
      return seed / 4294967296;
    };

    for (const route of existingRoutes) {
      const vehicle = existingVehicles.find((v) => v.route_id === route.route_id);
      if (!vehicle) continue;
      for (let hour = 6; hour <= 22; hour++) {
        const isPeak = hour === 8 || hour === 9 || hour === 17 || hour === 18;
        const isMid = hour === 7 || hour === 10 || hour === 16 || hour === 19;
        const baseRatio = isPeak ? 0.78 + rand() * 0.18 : isMid ? 0.52 + rand() * 0.18 : 0.22 + rand() * 0.22;
        const trips = isPeak ? 3 : 2;
        for (let t = 0; t < trips; t++) {
          const hh = String(hour).padStart(2, '0');
          const mm = String(Math.min(55, t * 18 + Math.floor(rand() * 5))).padStart(2, '0');
          const depStr = nextRideId % 10 === 0
            ? `${batchDate.slice(8, 10)}.${batchDate.slice(5, 7)}.${batchDate.slice(0, 4)} ${hh}:${mm}`
            : `${batchDate} ${hh}:${mm}:00`;
          const arrHour = hour + (route.distance_km > 15 ? 1 : 0);
          const arrMin = (Number(mm) + Math.round(route.distance_km * 2.2)) % 60;
          const arrStr = `${batchDate} ${String(Math.min(23, arrHour)).padStart(2, '0')}:${String(arrMin).padStart(2, '0')}:00`;

          const passengers = Math.max(
            6,
            Math.round(vehicle.capacity * baseRatio * demandMultiplier * (0.9 + rand() * 0.18))
          );

          const startStop = existingStops[route.route_id % existingStops.length];
          const endStop = existingStops[(route.route_id + 3) % existingStops.length];

          ridesRaw.push({
            ride_id: nextRideId,
            route_id: route.route_id,
            vehicle_id: vehicle.vehicle_id,
            start_stop_id: startStop.stop_id,
            end_stop_id: endStop.stop_id,
            departure_time: depStr,
            arrival_time: arrStr,
            passenger_count: passengers,
            ride_date: batchDate,
          });

          const paid = Math.round(passengers * (0.85 + rand() * 0.1));
          const fareMult = rand() < 0.2 ? 0.5 : 1.0;
          ticketsRaw.push({
            ticket_id: String(nextTicketId),
            ride_id: String(nextRideId),
            route_id: String(route.route_id),
            stop_id: String(startStop.stop_id),
            fare_type: fareMult === 0.5 ? 'student' : 'contactless',
            amount: (paid * route.base_fare * fareMult).toFixed(2),
            currency: 'UAH',
            purchased_at: `${batchDate} ${hh}:${mm}:00`,
          });

          nextRideId++;
          nextTicketId++;
        }
      }
    }

    if (injectDirtyRows && ridesRaw.length > 0) {
      // Inject 1 negative passenger count anomaly + 1 duplicate ride
      ridesRaw.push({
        ride_id: nextRideId + 500,
        route_id: 5,
        vehicle_id: 205,
        start_stop_id: 101,
        end_stop_id: 102,
        departure_time: `${batchDate} 12:15:00`,
        arrival_time: `${batchDate} 12:40:00`,
        passenger_count: -9,
        ride_date: batchDate,
      });
      ridesRaw.push({ ...ridesRaw[0] });
    }

    const routesRaw = readCsv(path.join(this.rawDir, 'routes.csv'));
    const stopsRaw = JSON.parse(fs.readFileSync(path.join(this.rawDir, 'stops.json'), 'utf-8')) as Record<string, unknown>[];
    const vehiclesRaw = readCsv(path.join(this.rawDir, 'vehicles.csv'));

    this.executeBatchPipeline(batchDate, {
      routesRaw,
      stopsRaw,
      vehiclesRaw,
      ridesRaw,
      ticketsRaw,
    });

    return this.getState();
  }

  private executeBatchPipeline(
    batchDate: string,
    raw: {
      routesRaw: Record<string, unknown>[];
      stopsRaw: Record<string, unknown>[];
      vehiclesRaw: Record<string, unknown>[];
      ridesRaw: Record<string, unknown>[];
      ticketsRaw: Record<string, unknown>[];
    }
  ): void {
    const startedAt = new Date().toISOString();

    // 1. EXTRACT -> staging.*_raw
    const nowIso = new Date().toISOString();
    const toStaging = (arr: Record<string, unknown>[], idKey: string, source: string): StagingRecord[] =>
      arr.map((item, idx) => ({
        id: idx + 1,
        raw_id: String(item[idKey] ?? ''),
        payload: item,
        source,
        batch_date: batchDate,
        ingested_at: nowIso,
      }));

    const stRoutes = toStaging(raw.routesRaw, 'route_id', 'csv_routes');
    const stStops = toStaging(raw.stopsRaw, 'stop_id', 'json_stops');
    const stVehicles = toStaging(raw.vehiclesRaw, 'vehicle_id', 'csv_vehicles');
    const stRides = toStaging(raw.ridesRaw, 'ride_id', 'json_rides');
    const stTickets = toStaging(raw.ticketsRaw, 'ticket_id', 'csv_tickets');

    this.state.stagingCounts = {
      routes_raw: this.state.stagingCounts.routes_raw + stRoutes.length,
      stops_raw: this.state.stagingCounts.stops_raw + stStops.length,
      vehicles_raw: this.state.stagingCounts.vehicles_raw + stVehicles.length,
      rides_raw: this.state.stagingCounts.rides_raw + stRides.length,
      tickets_raw: this.state.stagingCounts.tickets_raw + stTickets.length,
    };

    this.state.stagingSamples = {
      routes_raw: stRoutes.slice(0, 12),
      stops_raw: stStops.slice(0, 12),
      vehicles_raw: stVehicles.slice(0, 12),
      rides_raw: [...stRides.slice(0, 8), ...stRides.slice(-3)],
      tickets_raw: stTickets.slice(0, 12),
    };

    // 2. TRANSFORM (ODS cleaning, deduplication, type casting)
    let rowsRead = stRoutes.length + stStops.length + stVehicles.length + stRides.length + stTickets.length;
    let duplicatesRemoved = 0;
    let errorsCount = 0;

    // Routes
    const routeMap = new Map<number, OdsRoute>(this.state.ods.routes.map((r) => [r.route_id, r]));
    const batchRouteIds = new Set<number>();
    for (const row of raw.routesRaw) {
      const route_id = Number(row.route_id);
      const distance_km = Number(row.distance_km);
      const base_fare = Number(row.base_fare);
      if (!Number.isFinite(route_id) || !Number.isFinite(distance_km) || distance_km <= 0) {
        errorsCount++;
        continue;
      }
      if (batchRouteIds.has(route_id)) {
        duplicatesRemoved++;
        continue;
      }
      batchRouteIds.add(route_id);
      routeMap.set(route_id, {
        route_id,
        route_code: String(row.route_code ?? '').trim(),
        route_name: String(row.route_name ?? '').trim(),
        transport_type: normalizeTransportType(String(row.transport_type ?? 'Bus')),
        distance_km,
        base_fare: Number.isFinite(base_fare) ? base_fare : 8.0,
        is_active: String(row.is_active ?? 'true').toLowerCase() === 'true',
      });
    }
    this.state.ods.routes = Array.from(routeMap.values()).sort((a, b) => a.route_id - b.route_id);

    // Stops
    const stopMap = new Map<number, OdsStop>(this.state.ods.stops.map((s) => [s.stop_id, s]));
    const batchStopIds = new Set<number>();
    for (const row of raw.stopsRaw) {
      const stop_id = Number(row.stop_id);
      if (!Number.isFinite(stop_id)) {
        errorsCount++;
        continue;
      }
      if (batchStopIds.has(stop_id)) {
        duplicatesRemoved++;
        continue;
      }
      batchStopIds.add(stop_id);
      stopMap.set(stop_id, {
        stop_id,
        stop_name: String(row.stop_name ?? '').trim(),
        district: String(row.district ?? '').trim(),
        latitude: Number(row.latitude),
        longitude: Number(row.longitude),
        has_shelter: Boolean(row.has_shelter),
      });
    }
    this.state.ods.stops = Array.from(stopMap.values()).sort((a, b) => a.stop_id - b.stop_id);

    // Vehicles
    const vehicleMap = new Map<number, OdsVehicle>(this.state.ods.vehicles.map((v) => [v.vehicle_id, v]));
    const batchVehicleIds = new Set<number>();
    for (const row of raw.vehiclesRaw) {
      const vehicle_id = Number(row.vehicle_id);
      const capacity = Number(row.capacity);
      if (!Number.isFinite(vehicle_id) || !Number.isFinite(capacity) || capacity <= 0) {
        errorsCount++;
        continue;
      }
      if (batchVehicleIds.has(vehicle_id)) {
        duplicatesRemoved++;
        continue;
      }
      batchVehicleIds.add(vehicle_id);
      vehicleMap.set(vehicle_id, {
        vehicle_id,
        fleet_number: String(row.fleet_number ?? '').trim(),
        route_id: Number(row.route_id),
        transport_type: normalizeTransportType(String(row.transport_type ?? 'Bus')),
        capacity,
        cost_per_km: Number(row.cost_per_km),
        manufacture_year: Number(row.manufacture_year),
      });
    }
    this.state.ods.vehicles = Array.from(vehicleMap.values()).sort((a, b) => a.vehicle_id - b.vehicle_id);

    // Rides
    const rideMap = new Map<number, OdsRide>(this.state.ods.rides.map((r) => [r.ride_id, r]));
    const batchRideIds = new Set<number>();
    for (const row of raw.ridesRaw) {
      const ride_id = Number(row.ride_id);
      const passenger_count = Number(row.passenger_count);
      const dep = normalizeTimestamp(String(row.departure_time ?? ''));
      const arr = normalizeTimestamp(String(row.arrival_time ?? ''));
      if (!Number.isFinite(ride_id) || !dep || !arr || !Number.isFinite(passenger_count) || passenger_count < 0) {
        errorsCount++;
        continue;
      }
      if (batchRideIds.has(ride_id)) {
        duplicatesRemoved++;
        continue;
      }
      batchRideIds.add(ride_id);
      rideMap.set(ride_id, {
        ride_id,
        route_id: Number(row.route_id),
        vehicle_id: Number(row.vehicle_id),
        start_stop_id: Number(row.start_stop_id),
        end_stop_id: Number(row.end_stop_id),
        departure_time: dep,
        arrival_time: arr,
        passenger_count,
        ride_date: String(row.ride_date ?? batchDate),
      });
    }
    this.state.ods.rides = Array.from(rideMap.values());

    // Tickets
    const ticketMap = new Map<number, OdsTicket>(this.state.ods.tickets.map((t) => [t.ticket_id, t]));
    const batchTicketIds = new Set<number>();
    for (const row of raw.ticketsRaw) {
      const ticket_id = Number(row.ticket_id);
      const amount = Number(row.amount);
      if (!Number.isFinite(ticket_id) || !Number.isFinite(amount) || amount < 0) {
        errorsCount++;
        continue;
      }
      if (batchTicketIds.has(ticket_id)) {
        duplicatesRemoved++;
        continue;
      }
      batchTicketIds.add(ticket_id);
      ticketMap.set(ticket_id, {
        ticket_id,
        ride_id: Number(row.ride_id),
        route_id: Number(row.route_id),
        stop_id: Number(row.stop_id),
        fare_type: String(row.fare_type ?? 'contactless').trim().toLowerCase(),
        amount,
        currency: String(row.currency ?? 'UAH').trim(),
        purchased_at: String(row.purchased_at ?? ''),
      });
    }
    this.state.ods.tickets = Array.from(ticketMap.values());

    const rowsProcessed =
      batchRouteIds.size + batchStopIds.size + batchVehicleIds.size + batchRideIds.size + batchTicketIds.size;

    const odsFinishedAt = new Date().toISOString();
    this.state.auditRuns.unshift({
      run_id: this.state.auditRuns.length + 1,
      job_name: 'etl_transport_ods',
      batch_date: batchDate,
      run_started: startedAt,
      run_finished: odsFinishedAt,
      status: 'SUCCESS',
      rows_read: rowsRead,
      rows_processed: rowsProcessed,
      duplicates_removed: duplicatesRemoved,
      errors_count: errorsCount,
      log_text: `Очищено й оновлено ODS (дедуплікація: ${duplicatesRemoved}, відфільтровано аномалій: ${errorsCount})`,
    });

    // 3. LOAD -> DWH (transport_kpi + hourlyLoad)
    const dwhStartedAt = new Date().toISOString();
    if (!this.state.batchDates.includes(batchDate)) {
      this.state.batchDates.push(batchDate);
      this.state.batchDates.sort();
    }

    const ticketsByRide = new Map<number, number>();
    for (const t of this.state.ods.tickets) {
      ticketsByRide.set(t.ride_id, (ticketsByRide.get(t.ride_id) ?? 0) + t.amount);
    }

    const ridesForBatch = this.state.ods.rides.filter((r) => r.ride_date === batchDate);

    // Replace existing KPI & hourly entries for batchDate (idempotent upsert)
    this.state.transportKpi = this.state.transportKpi.filter((k) => k.kpi_date !== batchDate);
    this.state.hourlyLoad = this.state.hourlyLoad.filter((h) => h.kpi_date !== batchDate);

    for (const route of this.state.ods.routes) {
      const routeRides = ridesForBatch.filter((r) => r.route_id === route.route_id);
      if (routeRides.length === 0) continue;

      const vehicle = this.state.ods.vehicles.find((v) => v.route_id === route.route_id);
      const capacity = vehicle?.capacity ?? 100;
      const costPerKm = vehicle?.cost_per_km ?? 25;

      let totalPassengers = 0;
      let totalRevenue = 0;
      let totalOperatingCost = 0;
      let totalCapacity = 0;

      const hourBuckets = new Map<number, { passengers: number; rides: number }>();

      for (const ride of routeRides) {
        totalPassengers += ride.passenger_count;
        totalRevenue += ticketsByRide.get(ride.ride_id) ?? 0;
        totalOperatingCost += route.distance_km * costPerKm;
        totalCapacity += capacity;

        const hr = extractHour(ride.departure_time);
        const curr = hourBuckets.get(hr) ?? { passengers: 0, rides: 0 };
        curr.passengers += ride.passenger_count;
        curr.rides += 1;
        hourBuckets.set(hr, curr);
      }

      let peakHour = 8;
      let peakHourPassengers = -1;
      const sortedHours = Array.from(hourBuckets.entries()).sort((a, b) => a[0] - b[0]);
      for (const [hr, stats] of sortedHours) {
        this.state.hourlyLoad.push({
          kpi_date: batchDate,
          route_id: route.route_id,
          route_code: route.route_code,
          hour: hr,
          hour_label: `${String(hr).padStart(2, '0')}:00`,
          passengers: stats.passengers,
          rides: stats.rides,
        });
        if (stats.passengers > peakHourPassengers) {
          peakHourPassengers = stats.passengers;
          peakHour = hr;
        }
      }

      const avgPassengers = Number((totalPassengers / routeRides.length).toFixed(2));
      const revRounded = Number(totalRevenue.toFixed(2));
      const costRounded = Number(totalOperatingCost.toFixed(2));
      const netProfit = Number((revRounded - costRounded).toFixed(2));
      const profitMarginPct = revRounded > 0 ? Number(((netProfit / revRounded) * 100).toFixed(2)) : 0;
      const loadFactorPct = totalCapacity > 0 ? Number(((totalPassengers / totalCapacity) * 100).toFixed(2)) : 0;

      const nextHr = (peakHour + 1) % 24;
      const peakHourLabel = `${String(peakHour).padStart(2, '0')}:00–${String(nextHr).padStart(2, '0')}:00`;

      this.state.transportKpi.push({
        kpi_date: batchDate,
        route_id: route.route_id,
        route_code: route.route_code,
        route_name: route.route_name,
        transport_type: route.transport_type,
        total_rides: routeRides.length,
        total_passengers: totalPassengers,
        avg_passengers_per_ride: avgPassengers,
        total_revenue: revRounded,
        operating_cost: costRounded,
        net_profit: netProfit,
        profit_margin_pct: profitMarginPct,
        peak_hour: peakHour,
        peak_hour_label: peakHourLabel,
        peak_hour_passengers: peakHourPassengers,
        load_factor_pct: loadFactorPct,
      });
    }

    this.state.dwhCounts = {
      dim_date: this.state.batchDates.length,
      dim_route: this.state.ods.routes.length,
      dim_stop: this.state.ods.stops.length,
      dim_vehicle: this.state.ods.vehicles.length,
      fact_rides: this.state.ods.rides.length,
      transport_kpi: this.state.transportKpi.length,
    };

    this.state.auditRuns.unshift({
      run_id: this.state.auditRuns.length + 1,
      job_name: 'etl_transport_dwh',
      batch_date: batchDate,
      run_started: dwhStartedAt,
      run_finished: new Date().toISOString(),
      status: 'SUCCESS',
      rows_read: ridesForBatch.length,
      rows_processed: this.state.transportKpi.filter((k) => k.kpi_date === batchDate).length,
      duplicates_removed: 0,
      errors_count: 0,
      log_text: `Розраховано dwh.transport_kpi для ${batchDate} та архівовано у Parquet`,
    });
  }
}
