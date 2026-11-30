import { useMemo, useState } from 'react';
import { ArrowDown, ArrowUp, Search } from 'lucide-react';
import type { TransportKpiRow, WarehouseState } from '../types';

interface AnalyticsViewProps {
  warehouse: WarehouseState;
}

type SortKey =
  | 'route_code'
  | 'avg_passengers_per_ride'
  | 'total_revenue'
  | 'net_profit'
  | 'profit_margin_pct'
  | 'peak_hour'
  | 'load_factor_pct';

const TRANSPORT_LABELS: Record<string, string> = {
  All: 'Усі види',
  Metro: 'Метро',
  Tram: 'Трамвай',
  Trolleybus: 'Тролейбус',
  Bus: 'Автобус',
};

export function AnalyticsView({ warehouse }: AnalyticsViewProps) {
  const latestDate = warehouse.batchDates[warehouse.batchDates.length - 1] ?? '2026-11-29';
  const [selectedDate, setSelectedDate] = useState<string>(latestDate);
  const [transportFilter, setTransportFilter] = useState<string>('All');
  const [searchQuery, setSearchQuery] = useState<string>('');
  const [selectedRouteId, setSelectedRouteId] = useState<number | 'all'>('all');
  const [sortKey, setSortKey] = useState<SortKey>('net_profit');
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('desc');

  // Keep selectedDate valid if warehouse resets or adds new batch date
  const activeDate = warehouse.batchDates.includes(selectedDate) ? selectedDate : latestDate;

  const dateRows = useMemo(
    () => warehouse.transportKpi.filter((r) => r.kpi_date === activeDate),
    [warehouse.transportKpi, activeDate]
  );

  const filteredRows = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return dateRows
      .filter((row) => {
        if (transportFilter !== 'All' && row.transport_type !== transportFilter) return false;
        if (q) {
          const matchesCode = row.route_code.toLowerCase().includes(q);
          const matchesName = row.route_name.toLowerCase().includes(q);
          if (!matchesCode && !matchesName) return false;
        }
        return true;
      })
      .sort((a, b) => {
        const valA = a[sortKey];
        const valB = b[sortKey];
        if (typeof valA === 'string' && typeof valB === 'string') {
          return sortDir === 'asc' ? valA.localeCompare(valB) : valB.localeCompare(valA);
        }
        return sortDir === 'asc' ? Number(valA) - Number(valB) : Number(valB) - Number(valA);
      });
  }, [dateRows, transportFilter, searchQuery, sortKey, sortDir]);

  // Aggregate hourly load for either all routes or a selected route
  const hourlySeries = useMemo(() => {
    const relevantHours = warehouse.hourlyLoad.filter(
      (h) => h.kpi_date === activeDate && (selectedRouteId === 'all' || h.route_id === selectedRouteId)
    );
    const map = new Map<number, { hour: number; hour_label: string; passengers: number; rides: number }>();
    for (let hr = 6; hr <= 22; hr++) {
      map.set(hr, {
        hour: hr,
        hour_label: `${String(hr).padStart(2, '0')}:00`,
        passengers: 0,
        rides: 0,
      });
    }
    for (const item of relevantHours) {
      const existing = map.get(item.hour);
      if (existing) {
        existing.passengers += item.passengers;
        existing.rides += item.rides;
      }
    }
    return Array.from(map.values());
  }, [warehouse.hourlyLoad, activeDate, selectedRouteId]);

  const summary = useMemo(() => {
    const rows = filteredRows;
    const totalRides = rows.reduce((acc, r) => acc + r.total_rides, 0);
    const totalPassengers = rows.reduce((acc, r) => acc + r.total_passengers, 0);
    const totalRevenue = rows.reduce((acc, r) => acc + r.total_revenue, 0);
    const totalCost = rows.reduce((acc, r) => acc + r.operating_cost, 0);
    const netProfit = totalRevenue - totalCost;
    const avgPassengers = totalRides > 0 ? totalPassengers / totalRides : 0;
    const margin = totalRevenue > 0 ? (netProfit / totalRevenue) * 100 : 0;

    let cityPeak = hourlySeries[0] ?? { hour: 8, hour_label: '08:00', passengers: 0, rides: 0 };
    for (const pt of hourlySeries) {
      if (pt.passengers > cityPeak.passengers) cityPeak = pt;
    }

    return {
      totalRides,
      totalPassengers,
      avgPassengers,
      totalRevenue,
      totalCost,
      netProfit,
      margin,
      cityPeakLabel: `${cityPeak.hour_label}–${String((cityPeak.hour + 1) % 24).padStart(2, '0')}:00`,
      cityPeakPassengers: cityPeak.passengers,
    };
  }, [filteredRows, hourlySeries]);

  const maxHourlyPassengers = useMemo(
    () => Math.max(1, ...hourlySeries.map((h) => h.passengers)),
    [hourlySeries]
  );

  const maxRevenueOrCost = useMemo(
    () => Math.max(1, ...filteredRows.map((r) => Math.max(r.total_revenue, r.operating_cost))),
    [filteredRows]
  );

  const handleSort = (key: SortKey) => {
    if (sortKey === key) {
      setSortDir((prev) => (prev === 'asc' ? 'desc' : 'asc'));
    } else {
      setSortKey(key);
      setSortDir('desc');
    }
  };

  const renderSortIcon = (key: SortKey) => {
    if (sortKey !== key) return null;
    return sortDir === 'asc' ? <ArrowUp className="w-3.5 h-3.5 inline ml-1" /> : <ArrowDown className="w-3.5 h-3.5 inline ml-1" />;
  };

  return (
    <div className="space-y-6">
      {/* Workspace Filter Bar */}
      <div className="flex flex-col lg:flex-row lg:items-center lg:justify-between gap-4 pb-4 border-b border-slate-200">
        <div>
          <h1 className="text-2xl font-bold tracking-tight text-slate-900">
            Аналітика громадського транспорту
          </h1>
          <p className="text-sm text-slate-600 mt-1">
            Вітрина dwh.transport_kpi · Розрахунок у PySpark · Оновлення у режимі batch
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {/* Batch Date Selector */}
          <div className="flex items-center gap-1 p-1 bg-slate-100 rounded-lg border border-slate-200">
            {warehouse.batchDates.map((d) => (
              <button
                key={d}
                type="button"
                onClick={() => setSelectedDate(d)}
                className={`px-3 py-1.5 text-xs font-medium font-mono rounded-md transition-colors whitespace-nowrap shrink-0 cursor-pointer ${
                  activeDate === d
                    ? 'bg-white text-slate-900 shadow-xs'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {d}
              </button>
            ))}
          </div>

          {/* Transport Type Segmented Filter */}
          <div className="flex items-center gap-1 p-1 bg-slate-100 rounded-lg border border-slate-200">
            {(['All', 'Metro', 'Tram', 'Trolleybus', 'Bus'] as const).map((type) => (
              <button
                key={type}
                type="button"
                onClick={() => setTransportFilter(type)}
                className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap shrink-0 cursor-pointer ${
                  transportFilter === type
                    ? 'bg-white text-slate-900 shadow-xs'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {TRANSPORT_LABELS[type]}
              </button>
            ))}
          </div>
        </div>
      </div>

      {/* 4-Column KPI Summary Strip */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <div className="bg-white border border-slate-200 rounded-xl p-5">
          <div className="text-xs font-medium text-slate-500">Середній пасажиропотік на рейс</div>
          <div className="mt-2 flex items-baseline gap-2">
            <span className="text-2xl font-bold text-slate-900 font-mono tabular-nums">
              {summary.avgPassengers.toFixed(1)}
            </span>
            <span className="text-xs text-slate-500">пас./рейс</span>
          </div>
          <div className="mt-2 text-xs text-slate-500 font-mono tabular-nums">
            Усього: {summary.totalPassengers.toLocaleString('uk-UA')} пас.
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-xl p-5">
          <div className="text-xs font-medium text-slate-500">Чистий прибуток ліній</div>
          <div className="mt-2 flex items-baseline gap-2">
            <span
              className={`text-2xl font-bold font-mono tabular-nums ${
                summary.netProfit >= 0 ? 'text-emerald-700' : 'text-red-700'
              }`}
            >
              {summary.netProfit >= 0 ? '+' : ''}
              {summary.netProfit.toLocaleString('uk-UA', { minimumFractionDigits: 0, maximumFractionDigits: 0 })} ₴
            </span>
          </div>
          <div className="mt-2 text-xs text-slate-500 font-mono tabular-nums">
            Рентабельність: {summary.margin.toFixed(1)}% · Виручка {summary.totalRevenue.toLocaleString('uk-UA', { maximumFractionDigits: 0 })} ₴
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-xl p-5">
          <div className="text-xs font-medium text-slate-500">Час пікового навантаження</div>
          <div className="mt-2 flex items-baseline gap-2">
            <span className="text-2xl font-bold text-blue-700 font-mono tabular-nums">
              {summary.cityPeakLabel}
            </span>
          </div>
          <div className="mt-2 text-xs text-slate-500 font-mono tabular-nums">
            {summary.cityPeakPassengers.toLocaleString('uk-UA')} пасажирів за годину
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-xl p-5">
          <div className="text-xs font-medium text-slate-500">Виконано рейсів за добу</div>
          <div className="mt-2 flex items-baseline gap-2">
            <span className="text-2xl font-bold text-slate-900 font-mono tabular-nums">
              {summary.totalRides.toLocaleString('uk-UA')}
            </span>
            <span className="text-xs text-slate-500">рейсів</span>
          </div>
          <div className="mt-2 text-xs text-slate-500 font-mono tabular-nums">
            Активних маршрутів: {filteredRows.length}
          </div>
        </div>
      </div>

      {/* Charts Row: Hourly Peak Load + Line Profitability */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-stretch">
        {/* Peak Load Hours SVG Chart */}
        <div className="lg:col-span-7 bg-white border border-slate-200 rounded-xl p-6 flex flex-col justify-between">
          <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3 mb-5">
            <div>
              <h2 className="text-base font-semibold text-slate-900">
                Погодинне навантаження пасажиропотоку
              </h2>
              <p className="text-xs text-slate-500 mt-0.5">
                Виявлення ранкових та вечірніх пікових годин · Дата {activeDate}
              </p>
            </div>
            <select
              aria-label="Фільтр маршруту для погодинного графіка"
              value={selectedRouteId === 'all' ? 'all' : String(selectedRouteId)}
              onChange={(e) => setSelectedRouteId(e.target.value === 'all' ? 'all' : Number(e.target.value))}
              className="px-3 py-1.5 text-xs font-medium bg-slate-50 border border-slate-200 rounded-lg text-slate-800 focus:outline-none focus:ring-2 focus:ring-blue-600"
            >
              <option value="all">Усі маршрути (сумарно)</option>
              {dateRows.map((r) => (
                <option key={r.route_id} value={r.route_id}>
                  {r.route_code} — {r.route_name}
                </option>
              ))}
            </select>
          </div>

          <div className="w-full overflow-x-auto">
            <svg viewBox="0 0 680 230" className="w-full h-56 select-none" role="img" aria-label="Погодинний графік пасажиропотоку">
              {/* Horizontal grid lines */}
              {[0, 0.25, 0.5, 0.75, 1].map((ratio) => {
                const y = 190 - ratio * 155;
                const labelVal = Math.round(maxHourlyPassengers * ratio);
                return (
                  <g key={ratio}>
                    <line x1="48" y1={y} x2="665" y2={y} stroke="#E2E8F0" strokeDasharray={ratio === 0 ? undefined : '3 3'} />
                    <text x="42" y={y + 4} textAnchor="end" className="fill-slate-400 text-[10px] font-mono">
                      {labelVal}
                    </text>
                  </g>
                );
              })}

              {/* Bars */}
              {hourlySeries.map((pt, idx) => {
                const barWidth = 24;
                const gap = 11;
                const x = 58 + idx * (barWidth + gap);
                const height = Math.max(2, (pt.passengers / maxHourlyPassengers) * 155);
                const y = 190 - height;
                const isPeak = pt.passengers >= maxHourlyPassengers * 0.8;

                return (
                  <g key={pt.hour}>
                    <rect
                      x={x}
                      y={y}
                      width={barWidth}
                      height={height}
                      rx="3"
                      fill={isPeak ? '#1D4ED8' : '#94A3B8'}
                      className="transition-opacity hover:opacity-85"
                    >
                      <title>{`${pt.hour_label}: ${pt.passengers.toLocaleString('uk-UA')} пас. (${pt.rides} рейсів)`}</title>
                    </rect>
                    {isPeak && (
                      <text
                        x={x + barWidth / 2}
                        y={y - 6}
                        textAnchor="middle"
                        className="fill-blue-700 text-[10px] font-mono font-semibold"
                      >
                        {pt.passengers}
                      </text>
                    )}
                    <text
                      x={x + barWidth / 2}
                      y="210"
                      textAnchor="middle"
                      className={`text-[10px] font-mono ${isPeak ? 'fill-slate-900 font-semibold' : 'fill-slate-500'}`}
                    >
                      {String(pt.hour).padStart(2, '0')}
                    </text>
                  </g>
                );
              })}
            </svg>
          </div>
          <div className="flex items-center justify-between text-xs text-slate-500 pt-3 border-t border-slate-100">
            <span>Синій колір позначає години пікового навантаження (&ge;80% від максимуму)</span>
            <span className="font-mono">Години доби (06:00–22:00)</span>
          </div>
        </div>

        {/* Line Profitability Comparison */}
        <div className="lg:col-span-5 bg-white border border-slate-200 rounded-xl p-6 flex flex-col justify-between">
          <div className="mb-4">
            <h2 className="text-base font-semibold text-slate-900">
              Прибутковість кожної лінії
            </h2>
            <p className="text-xs text-slate-500 mt-0.5">
              Виручка від квитків проти експлуатаційних витрат (UAH)
            </p>
          </div>

          <div className="space-y-3.5 flex-1">
            {filteredRows.slice(0, 8).map((row) => {
              const revPct = (row.total_revenue / maxRevenueOrCost) * 100;
              const costPct = (row.operating_cost / maxRevenueOrCost) * 100;
              const profitable = row.net_profit >= 0;
              return (
                <div key={row.route_id} className="space-y-1">
                  <div className="flex items-center justify-between text-xs">
                    <span className="font-medium text-slate-800 truncate max-w-[200px]">
                      <span className="font-mono font-semibold text-slate-900 mr-1.5">{row.route_code}</span>
                      {row.route_name}
                    </span>
                    <span
                      className={`font-mono tabular-nums font-semibold ${
                        profitable ? 'text-emerald-700' : 'text-red-700'
                      }`}
                    >
                      {profitable ? '+' : ''}
                      {row.net_profit.toLocaleString('uk-UA', { maximumFractionDigits: 0 })} ₴ ({row.profit_margin_pct.toFixed(1)}%)
                    </span>
                  </div>
                  <div className="space-y-1">
                    <div className="h-2 w-full bg-slate-100 rounded-xs overflow-hidden">
                      <div
                        className="h-full bg-blue-600 rounded-xs"
                        style={{ width: `${Math.min(100, revPct)}%` }}
                        title={`Виручка: ${row.total_revenue.toFixed(2)} UAH`}
                      />
                    </div>
                    <div className="h-1.5 w-full bg-slate-100 rounded-xs overflow-hidden">
                      <div
                        className="h-full bg-slate-400 rounded-xs"
                        style={{ width: `${Math.min(100, costPct)}%` }}
                        title={`Витрати: ${row.operating_cost.toFixed(2)} UAH`}
                      />
                    </div>
                  </div>
                </div>
              );
            })}
          </div>

          <div className="flex items-center gap-5 text-xs text-slate-500 pt-3 mt-3 border-t border-slate-100">
            <span className="flex items-center gap-1.5">
              <span className="w-3 h-2 bg-blue-600 inline-block rounded-xs" /> Виручка
            </span>
            <span className="flex items-center gap-1.5">
              <span className="w-3 h-1.5 bg-slate-400 inline-block rounded-xs" /> Собівартість
            </span>
          </div>
        </div>
      </div>

      {/* Main dwh.transport_kpi Table */}
      <div className="bg-white border border-slate-200 rounded-xl overflow-hidden">
        <div className="px-6 py-4 border-b border-slate-200 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
          <div>
            <h2 className="text-base font-semibold text-slate-900">
              Таблиця dwh.transport_kpi
            </h2>
            <p className="text-xs text-slate-500 mt-0.5">
              Агреговані показники маршрутів за {activeDate} · Клікніть по заголовку стовпця для сортування
            </p>
          </div>
          <div className="relative w-full sm:w-64">
            <Search className="w-4 h-4 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2" />
            <input
              type="text"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Пошук маршруту або коду..."
              className="w-full pl-9 pr-3 py-1.5 text-sm bg-slate-50 border border-slate-200 rounded-lg focus:outline-none focus:ring-2 focus:ring-blue-600"
            />
          </div>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="bg-slate-50 border-b border-slate-200 text-xs font-medium text-slate-600">
                <th className="py-2.5 px-4">
                  <button type="button" onClick={() => handleSort('route_code')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Маршрут {renderSortIcon('route_code')}
                  </button>
                </th>
                <th className="py-2.5 px-4">Тип</th>
                <th className="py-2.5 px-4 text-right">Рейсів</th>
                <th className="py-2.5 px-4 text-right">
                  <button type="button" onClick={() => handleSort('avg_passengers_per_ride')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Сер. пас./рейс {renderSortIcon('avg_passengers_per_ride')}
                  </button>
                </th>
                <th className="py-2.5 px-4 text-right">
                  <button type="button" onClick={() => handleSort('total_revenue')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Виручка (₴) {renderSortIcon('total_revenue')}
                  </button>
                </th>
                <th className="py-2.5 px-4 text-right">Витрати (₴)</th>
                <th className="py-2.5 px-4 text-right">
                  <button type="button" onClick={() => handleSort('net_profit')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Прибуток (₴) {renderSortIcon('net_profit')}
                  </button>
                </th>
                <th className="py-2.5 px-4 text-right">
                  <button type="button" onClick={() => handleSort('profit_margin_pct')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Маржа % {renderSortIcon('profit_margin_pct')}
                  </button>
                </th>
                <th className="py-2.5 px-4">
                  <button type="button" onClick={() => handleSort('peak_hour')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Пікова година {renderSortIcon('peak_hour')}
                  </button>
                </th>
                <th className="py-2.5 px-4 text-right">
                  <button type="button" onClick={() => handleSort('load_factor_pct')} className="hover:text-slate-900 cursor-pointer whitespace-nowrap">
                    Заповн. % {renderSortIcon('load_factor_pct')}
                  </button>
                </th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 text-sm">
              {filteredRows.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-10 text-center text-slate-500">
                    За обраними фільтрами маршрутів не знайдено. Спробуйте скинути пошук або тип транспорту.
                  </td>
                </tr>
              ) : (
                filteredRows.map((row: TransportKpiRow) => {
                  const profitable = row.net_profit >= 0;
                  return (
                    <tr key={`${row.kpi_date}-${row.route_id}`} className="hover:bg-slate-50 transition-colors">
                      <td className="py-2.5 px-4">
                        <div className="font-medium text-slate-900">
                          <span className="font-mono font-semibold mr-2 text-blue-700">{row.route_code}</span>
                          {row.route_name}
                        </div>
                      </td>
                      <td className="py-2.5 px-4 text-xs text-slate-600 whitespace-nowrap">
                        {TRANSPORT_LABELS[row.transport_type] ?? row.transport_type}
                      </td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-700">
                        {row.total_rides}
                      </td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums font-medium text-slate-900">
                        {row.avg_passengers_per_ride.toFixed(1)}
                      </td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-700">
                        {row.total_revenue.toLocaleString('uk-UA', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                      </td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-500">
                        {row.operating_cost.toLocaleString('uk-UA', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                      </td>
                      <td
                        className={`py-2.5 px-4 text-right font-mono tabular-nums font-semibold ${
                          profitable ? 'text-emerald-700' : 'text-red-700'
                        }`}
                      >
                        {profitable ? '+' : ''}
                        {row.net_profit.toLocaleString('uk-UA', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                      </td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">
                        <span className={profitable ? 'text-emerald-700' : 'text-red-700'}>
                          {row.profit_margin_pct.toFixed(1)}% ({profitable ? 'Прибуткова' : 'Збиткова'})
                        </span>
                      </td>
                      <td className="py-2.5 px-4 font-mono tabular-nums text-xs text-slate-700 whitespace-nowrap">
                        {row.peak_hour_label} · {row.peak_hour_passengers} пас.
                      </td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-700">
                        {row.load_factor_pct.toFixed(1)}%
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
