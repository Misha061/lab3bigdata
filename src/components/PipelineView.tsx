import { useState } from 'react';
import { Play, RotateCcw } from 'lucide-react';
import type { WarehouseState } from '../types';

interface PipelineViewProps {
  warehouse: WarehouseState;
  onRunBatch: (batchDate: string, demandMultiplier: number, injectDirtyRows: boolean) => Promise<void>;
  onReset: () => Promise<void>;
  isBusy: boolean;
}

type LayerTab = 'audit' | 'staging' | 'ods';
type OdsSubTab = 'routes' | 'stops' | 'vehicles' | 'rides' | 'tickets';
type StagingSubTab = 'routes_raw' | 'stops_raw' | 'vehicles_raw' | 'rides_raw' | 'tickets_raw';

export function PipelineView({ warehouse, onRunBatch, onReset, isBusy }: PipelineViewProps) {
  const [batchDate, setBatchDate] = useState<string>('2026-11-30');
  const [demandMultiplier, setDemandMultiplier] = useState<number>(1.15);
  const [injectDirtyRows, setInjectDirtyRows] = useState<boolean>(true);
  const [layerTab, setLayerTab] = useState<LayerTab>('audit');
  const [odsSubTab, setOdsSubTab] = useState<OdsSubTab>('routes');
  const [stagingSubTab, setStagingSubTab] = useState<StagingSubTab>('rides_raw');
  const [feedback, setFeedback] = useState<string | null>(null);

  const handleTriggerBatch = async () => {
    setFeedback(null);
    await onRunBatch(batchDate, demandMultiplier, injectDirtyRows);
    setFeedback(`Batch-оновлення за ${batchDate} успішно виконано: Staging → ODS → DWH (transport_kpi)`);
  };

  const handleReset = async () => {
    setFeedback(null);
    await onReset();
    setFeedback('Сховище скинуто до початкового стану (партія 2026-11-29).');
  };

  return (
    <div className="space-y-6">
      {/* Header & Batch Controls */}
      <div className="bg-white border border-slate-200 rounded-xl p-6">
        <div className="flex flex-col lg:flex-row lg:items-center lg:justify-between gap-4 pb-5 border-b border-slate-100">
          <div>
            <h1 className="text-xl font-bold text-slate-900">
              Періодичний Batch ETL-пайплайн
            </h1>
            <p className="text-sm text-slate-600 mt-1">
              Імітація щоденного запуску spark-submit з інкрементальним оновленням Staging → ODS → DWH (transport_kpi) та журналом audit.etl_runs
            </p>
          </div>
          <button
            type="button"
            disabled={isBusy}
            onClick={handleReset}
            className="inline-flex items-center gap-2 px-3.5 py-2 text-xs font-medium text-slate-700 bg-slate-100 hover:bg-slate-200 rounded-lg transition-colors whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
          >
            <RotateCcw className="w-3.5 h-3.5" />
            Скинути сховище
          </button>
        </div>

        <div className="mt-5 grid grid-cols-1 md:grid-cols-12 gap-4 items-end">
          <div className="md:col-span-3">
            <label htmlFor="batch-date-input" className="block text-xs font-medium text-slate-600 mb-1.5">
              Дата нової партії (batch_date)
            </label>
            <input
              id="batch-date-input"
              type="date"
              value={batchDate}
              onChange={(e) => setBatchDate(e.target.value)}
              className="w-full px-3 py-2 text-sm font-mono bg-slate-50 border border-slate-200 rounded-lg focus:outline-none focus:ring-2 focus:ring-blue-600"
            />
          </div>

          <div className="md:col-span-4">
            <label htmlFor="demand-profile" className="block text-xs font-medium text-slate-600 mb-1.5">
              Профіль пасажиропотоку дня
            </label>
            <select
              id="demand-profile"
              value={String(demandMultiplier)}
              onChange={(e) => setDemandMultiplier(Number(e.target.value))}
              className="w-full px-3 py-2 text-sm bg-slate-50 border border-slate-200 rounded-lg focus:outline-none focus:ring-2 focus:ring-blue-600"
            >
              <option value="1">Стандартний будній день (1.00x)</option>
              <option value="1.15">Підвищене навантаження / непогода (1.15x)</option>
              <option value="1.3">День масових заходів (1.30x)</option>
              <option value="0.72">Вихідний день (0.72x)</option>
            </select>
          </div>

          <div className="md:col-span-3 flex items-center h-10">
            <label className="inline-flex items-center gap-2 text-xs text-slate-700 cursor-pointer select-none">
              <input
                type="checkbox"
                checked={injectDirtyRows}
                onChange={(e) => setInjectDirtyRows(e.target.checked)}
                className="w-4 h-4 rounded border-slate-300 text-blue-600 focus:ring-blue-600"
              />
              Додати тестові аномалії (дублікат + пасажири &lt; 0)
            </label>
          </div>

          <div className="md:col-span-2 flex justify-end">
            <button
              type="button"
              disabled={isBusy}
              onClick={handleTriggerBatch}
              className="w-full inline-flex items-center justify-center gap-2 px-4 py-2 text-sm font-medium text-white bg-blue-700 hover:bg-blue-800 rounded-lg transition-colors whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
            >
              <Play className="w-4 h-4" />
              {isBusy ? 'Виконання...' : 'Запустити Batch'}
            </button>
          </div>
        </div>

        {feedback && (
          <div className="mt-4 px-4 py-2.5 text-xs font-medium text-emerald-800 bg-emerald-50 border border-emerald-200 rounded-lg">
            {feedback}
          </div>
        )}
      </div>

      {/* Architecture Flow Summary */}
      <div className="grid grid-cols-1 md:grid-cols-4 gap-4">
        <div className="bg-white border border-slate-200 rounded-xl p-4">
          <div className="text-xs font-medium text-slate-500">01. Staging (JSONB сирі)</div>
          <div className="mt-2 space-y-1 text-xs font-mono tabular-nums text-slate-700">
            <div className="flex justify-between"><span>staging.routes_raw</span><span>{warehouse.stagingCounts.routes_raw}</span></div>
            <div className="flex justify-between"><span>staging.stops_raw</span><span>{warehouse.stagingCounts.stops_raw}</span></div>
            <div className="flex justify-between"><span>staging.vehicles_raw</span><span>{warehouse.stagingCounts.vehicles_raw}</span></div>
            <div className="flex justify-between"><span>staging.rides_raw</span><span>{warehouse.stagingCounts.rides_raw}</span></div>
            <div className="flex justify-between"><span>staging.tickets_raw</span><span>{warehouse.stagingCounts.tickets_raw}</span></div>
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-xl p-4">
          <div className="text-xs font-medium text-slate-500">02. ODS (Нормалізовані)</div>
          <div className="mt-2 space-y-1 text-xs font-mono tabular-nums text-slate-700">
            <div className="flex justify-between"><span>ods.routes</span><span>{warehouse.ods.routes.length}</span></div>
            <div className="flex justify-between"><span>ods.stops</span><span>{warehouse.ods.stops.length}</span></div>
            <div className="flex justify-between"><span>ods.vehicles</span><span>{warehouse.ods.vehicles.length}</span></div>
            <div className="flex justify-between"><span>ods.rides</span><span>{warehouse.ods.rides.length}</span></div>
            <div className="flex justify-between"><span>ods.tickets</span><span>{warehouse.ods.tickets.length}</span></div>
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-xl p-4">
          <div className="text-xs font-medium text-slate-500">03. DWH (Зірка + SCD2)</div>
          <div className="mt-2 space-y-1 text-xs font-mono tabular-nums text-slate-700">
            <div className="flex justify-between"><span>dwh.dim_date</span><span>{warehouse.dwhCounts.dim_date}</span></div>
            <div className="flex justify-between"><span>dwh.dim_route</span><span>{warehouse.dwhCounts.dim_route}</span></div>
            <div className="flex justify-between"><span>dwh.dim_vehicle</span><span>{warehouse.dwhCounts.dim_vehicle}</span></div>
            <div className="flex justify-between"><span>dwh.fact_rides</span><span>{warehouse.dwhCounts.fact_rides}</span></div>
            <div className="flex justify-between font-semibold text-blue-700"><span>dwh.transport_kpi</span><span>{warehouse.dwhCounts.transport_kpi}</span></div>
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-xl p-4">
          <div className="text-xs font-medium text-slate-500">04. Audit &amp; Parquet</div>
          <div className="mt-2 space-y-1 text-xs font-mono tabular-nums text-slate-700">
            <div className="flex justify-between"><span>Запусків audit.etl_runs</span><span>{warehouse.auditRuns.length}</span></div>
            <div className="flex justify-between"><span>Оброблено дат</span><span>{warehouse.batchDates.length}</span></div>
            <div className="flex justify-between">
              <span>Видалено дублікатів</span>
              <span>{warehouse.auditRuns.reduce((s, r) => s + r.duplicates_removed, 0)}</span>
            </div>
            <div className="flex justify-between">
              <span>Відхилено аномалій</span>
              <span>{warehouse.auditRuns.reduce((s, r) => s + r.errors_count, 0)}</span>
            </div>
          </div>
        </div>
      </div>

      {/* Layer Inspector */}
      <div className="bg-white border border-slate-200 rounded-xl overflow-hidden">
        <div className="px-6 py-3.5 border-b border-slate-200 flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-1 p-1 bg-slate-100 rounded-lg border border-slate-200">
            <button
              type="button"
              onClick={() => setLayerTab('audit')}
              className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
                layerTab === 'audit' ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              Журнал audit.etl_runs
            </button>
            <button
              type="button"
              onClick={() => setLayerTab('staging')}
              className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
                layerTab === 'staging' ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              Шар Staging (JSONB)
            </button>
            <button
              type="button"
              onClick={() => setLayerTab('ods')}
              className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
                layerTab === 'ods' ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              Шар ODS (Очищені таблиці)
            </button>
          </div>

          {layerTab === 'staging' && (
            <div className="flex flex-wrap items-center gap-1">
              {(['routes_raw', 'stops_raw', 'vehicles_raw', 'rides_raw', 'tickets_raw'] as const).map((t) => (
                <button
                  key={t}
                  type="button"
                  onClick={() => setStagingSubTab(t)}
                  className={`px-2.5 py-1 text-xs font-mono rounded-md cursor-pointer ${
                    stagingSubTab === t ? 'bg-blue-50 text-blue-700 font-semibold' : 'text-slate-600 hover:bg-slate-100'
                  }`}
                >
                  {t}
                </button>
              ))}
            </div>
          )}

          {layerTab === 'ods' && (
            <div className="flex flex-wrap items-center gap-1">
              {(['routes', 'stops', 'vehicles', 'rides', 'tickets'] as const).map((t) => (
                <button
                  key={t}
                  type="button"
                  onClick={() => setOdsSubTab(t)}
                  className={`px-2.5 py-1 text-xs font-mono rounded-md cursor-pointer ${
                    odsSubTab === t ? 'bg-blue-50 text-blue-700 font-semibold' : 'text-slate-600 hover:bg-slate-100'
                  }`}
                >
                  ods.{t}
                </button>
              ))}
            </div>
          )}
        </div>

        {layerTab === 'audit' && (
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="bg-slate-50 border-b border-slate-200 text-xs font-medium text-slate-600">
                  <th className="py-2.5 px-4">ID</th>
                  <th className="py-2.5 px-4">Завдання (job_name)</th>
                  <th className="py-2.5 px-4">Дата партії</th>
                  <th className="py-2.5 px-4">Статус</th>
                  <th className="py-2.5 px-4 text-right">Зчитано</th>
                  <th className="py-2.5 px-4 text-right">Оброблено</th>
                  <th className="py-2.5 px-4 text-right">Дублікати</th>
                  <th className="py-2.5 px-4 text-right">Аномалії</th>
                  <th className="py-2.5 px-4">Повідомлення</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 text-xs">
                {warehouse.auditRuns.map((run) => (
                  <tr key={run.run_id} className="hover:bg-slate-50">
                    <td className="py-2.5 px-4 font-mono tabular-nums text-slate-500">#{run.run_id}</td>
                    <td className="py-2.5 px-4 font-mono font-medium text-slate-900">{run.job_name}</td>
                    <td className="py-2.5 px-4 font-mono tabular-nums text-slate-700">{run.batch_date}</td>
                    <td className="py-2.5 px-4 font-mono font-semibold text-emerald-700">{run.status}</td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums">{run.rows_read}</td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums">{run.rows_processed}</td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-amber-700">{run.duplicates_removed}</td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-red-700">{run.errors_count}</td>
                    <td className="py-2.5 px-4 text-slate-600">{run.log_text}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {layerTab === 'staging' && (
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="bg-slate-50 border-b border-slate-200 text-xs font-medium text-slate-600">
                  <th className="py-2.5 px-4">raw_id</th>
                  <th className="py-2.5 px-4">source</th>
                  <th className="py-2.5 px-4">batch_date</th>
                  <th className="py-2.5 px-4">payload (JSONB)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 text-xs">
                {warehouse.stagingSamples[stagingSubTab].map((rec, idx) => (
                  <tr key={`${rec.raw_id}-${idx}`} className="hover:bg-slate-50">
                    <td className="py-2.5 px-4 font-mono text-slate-700">{rec.raw_id}</td>
                    <td className="py-2.5 px-4 font-mono text-slate-600">{rec.source}</td>
                    <td className="py-2.5 px-4 font-mono text-slate-600">{rec.batch_date}</td>
                    <td className="py-2.5 px-4 font-mono text-slate-800 break-all">
                      {JSON.stringify(rec.payload)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {layerTab === 'ods' && (
          <div className="overflow-x-auto">
            {odsSubTab === 'routes' && (
              <table className="w-full text-left border-collapse text-xs">
                <thead>
                  <tr className="bg-slate-50 border-b border-slate-200 font-medium text-slate-600">
                    <th className="py-2.5 px-4">route_id</th>
                    <th className="py-2.5 px-4">route_code</th>
                    <th className="py-2.5 px-4">route_name</th>
                    <th className="py-2.5 px-4">transport_type</th>
                    <th className="py-2.5 px-4 text-right">distance_km</th>
                    <th className="py-2.5 px-4 text-right">base_fare</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {warehouse.ods.routes.map((r) => (
                    <tr key={r.route_id} className="hover:bg-slate-50">
                      <td className="py-2.5 px-4 font-mono">{r.route_id}</td>
                      <td className="py-2.5 px-4 font-mono font-semibold text-blue-700">{r.route_code}</td>
                      <td className="py-2.5 px-4 text-slate-900">{r.route_name}</td>
                      <td className="py-2.5 px-4 font-mono">{r.transport_type}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{r.distance_km.toFixed(1)}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{r.base_fare.toFixed(2)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
            {odsSubTab === 'stops' && (
              <table className="w-full text-left border-collapse text-xs">
                <thead>
                  <tr className="bg-slate-50 border-b border-slate-200 font-medium text-slate-600">
                    <th className="py-2.5 px-4">stop_id</th>
                    <th className="py-2.5 px-4">stop_name</th>
                    <th className="py-2.5 px-4">district</th>
                    <th className="py-2.5 px-4 text-right">latitude</th>
                    <th className="py-2.5 px-4 text-right">longitude</th>
                    <th className="py-2.5 px-4">has_shelter</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {warehouse.ods.stops.map((s) => (
                    <tr key={s.stop_id} className="hover:bg-slate-50">
                      <td className="py-2.5 px-4 font-mono">{s.stop_id}</td>
                      <td className="py-2.5 px-4 text-slate-900">{s.stop_name}</td>
                      <td className="py-2.5 px-4 text-slate-600">{s.district}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{s.latitude.toFixed(4)}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{s.longitude.toFixed(4)}</td>
                      <td className="py-2.5 px-4 font-mono">{s.has_shelter ? 'Так' : 'Ні'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
            {odsSubTab === 'vehicles' && (
              <table className="w-full text-left border-collapse text-xs">
                <thead>
                  <tr className="bg-slate-50 border-b border-slate-200 font-medium text-slate-600">
                    <th className="py-2.5 px-4">vehicle_id</th>
                    <th className="py-2.5 px-4">fleet_number</th>
                    <th className="py-2.5 px-4">route_id</th>
                    <th className="py-2.5 px-4">transport_type</th>
                    <th className="py-2.5 px-4 text-right">capacity</th>
                    <th className="py-2.5 px-4 text-right">cost_per_km</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {warehouse.ods.vehicles.map((v) => (
                    <tr key={v.vehicle_id} className="hover:bg-slate-50">
                      <td className="py-2.5 px-4 font-mono">{v.vehicle_id}</td>
                      <td className="py-2.5 px-4 font-mono font-semibold text-slate-900">{v.fleet_number}</td>
                      <td className="py-2.5 px-4 font-mono">{v.route_id}</td>
                      <td className="py-2.5 px-4 font-mono">{v.transport_type}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{v.capacity}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{v.cost_per_km.toFixed(2)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
            {odsSubTab === 'rides' && (
              <table className="w-full text-left border-collapse text-xs">
                <thead>
                  <tr className="bg-slate-50 border-b border-slate-200 font-medium text-slate-600">
                    <th className="py-2.5 px-4">ride_id</th>
                    <th className="py-2.5 px-4">route_id</th>
                    <th className="py-2.5 px-4">vehicle_id</th>
                    <th className="py-2.5 px-4">departure_time (нормаліз.)</th>
                    <th className="py-2.5 px-4 text-right">passenger_count</th>
                    <th className="py-2.5 px-4">ride_date</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {warehouse.ods.rides.slice(0, 20).map((r) => (
                    <tr key={r.ride_id} className="hover:bg-slate-50">
                      <td className="py-2.5 px-4 font-mono">{r.ride_id}</td>
                      <td className="py-2.5 px-4 font-mono">{r.route_id}</td>
                      <td className="py-2.5 px-4 font-mono">{r.vehicle_id}</td>
                      <td className="py-2.5 px-4 font-mono text-slate-700">{r.departure_time}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums font-medium">{r.passenger_count}</td>
                      <td className="py-2.5 px-4 font-mono">{r.ride_date}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
            {odsSubTab === 'tickets' && (
              <table className="w-full text-left border-collapse text-xs">
                <thead>
                  <tr className="bg-slate-50 border-b border-slate-200 font-medium text-slate-600">
                    <th className="py-2.5 px-4">ticket_id</th>
                    <th className="py-2.5 px-4">ride_id</th>
                    <th className="py-2.5 px-4">route_id</th>
                    <th className="py-2.5 px-4">fare_type</th>
                    <th className="py-2.5 px-4 text-right">amount</th>
                    <th className="py-2.5 px-4">purchased_at</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {warehouse.ods.tickets.slice(0, 20).map((t) => (
                    <tr key={t.ticket_id} className="hover:bg-slate-50">
                      <td className="py-2.5 px-4 font-mono">{t.ticket_id}</td>
                      <td className="py-2.5 px-4 font-mono">{t.ride_id}</td>
                      <td className="py-2.5 px-4 font-mono">{t.route_id}</td>
                      <td className="py-2.5 px-4 font-mono">{t.fare_type}</td>
                      <td className="py-2.5 px-4 text-right font-mono tabular-nums">{t.amount.toFixed(2)} {t.currency}</td>
                      <td className="py-2.5 px-4 font-mono text-slate-600">{t.purchased_at}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
