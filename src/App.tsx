import { useEffect, useState } from 'react';
import { AnalyticsView } from './components/AnalyticsView';
import { PipelineView } from './components/PipelineView';
import type { WarehouseState } from './types';

type ActiveSection = 'analytics' | 'pipeline';

const NAV_ITEMS: { id: ActiveSection; label: string }[] = [
  { id: 'analytics', label: 'Аналітика KPI' },
  { id: 'pipeline', label: 'ETL Пайплайн' },
];

export default function App() {
  const [activeSection, setActiveSection] = useState<ActiveSection>('analytics');
  const [warehouse, setWarehouse] = useState<WarehouseState | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [isBusy, setIsBusy] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    async function loadInitial() {
      try {
        const whRes = await fetch('/api/warehouse');
        if (!whRes.ok) {
          throw new Error('Не вдалося завантажити дані сховища.');
        }
        const whData = (await whRes.json()) as WarehouseState;
        if (!cancelled) {
          setWarehouse(whData);
          setLoading(false);
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : 'Помилка завантаження');
          setLoading(false);
        }
      }
    }
    loadInitial();
    return () => {
      cancelled = true;
    };
  }, []);

  const handleRunBatch = async (
    batchDate: string,
    demandMultiplier: number,
    injectDirtyRows: boolean
  ) => {
    setIsBusy(true);
    setError(null);
    try {
      const res = await fetch('/api/etl/run-batch', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ batchDate, demandMultiplier, injectDirtyRows }),
      });
      if (!res.ok) {
        const errBody = (await res.json().catch(() => ({}))) as { error?: string };
        throw new Error(errBody.error ?? 'Помилка виконання batch ETL');
      }
      const updated = (await res.json()) as WarehouseState;
      setWarehouse(updated);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Помилка запуску batch');
    } finally {
      setIsBusy(false);
    }
  };

  const handleReset = async () => {
    setIsBusy(true);
    setError(null);
    try {
      const res = await fetch('/api/etl/reset', { method: 'POST' });
      if (!res.ok) throw new Error('Не вдалося скинути сховище');
      const updated = (await res.json()) as WarehouseState;
      setWarehouse(updated);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Помилка скидання');
    } finally {
      setIsBusy(false);
    }
  };

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900 flex flex-col">
      {/* Three-Zone Top Bar Contract */}
      <header className="bg-white border-b border-slate-200 sticky top-0 z-30">
        <div className="max-w-7xl mx-auto px-6 h-16 flex items-center justify-between gap-8">
          {/* Zone 1: Single text wordmark */}
          <a
            href="#analytics"
            onClick={(e) => {
              e.preventDefault();
              setActiveSection('analytics');
            }}
            className="text-lg font-bold tracking-tight text-slate-900 whitespace-nowrap shrink-0"
          >
            Транспортна аналітика
          </a>

          {/* Navigation */}
          <nav className="flex items-center gap-6 overflow-x-auto">
            {NAV_ITEMS.map((item) => {
              const active = activeSection === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => setActiveSection(item.id)}
                  className={`py-2 text-sm font-medium whitespace-nowrap shrink-0 border-b-2 transition-colors cursor-pointer ${
                    active
                      ? 'border-blue-700 text-slate-900'
                      : 'border-transparent text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {item.label}
                </button>
              );
            })}
          </nav>
        </div>
      </header>

      {/* Main Content Viewport */}
      <main className="flex-1 max-w-7xl w-full mx-auto px-6 py-8">
        {error && (
          <div className="mb-6 px-4 py-3 text-sm text-red-800 bg-red-50 border border-red-200 rounded-xl">
            {error}
          </div>
        )}

        {loading || !warehouse ? (
          <div className="space-y-6" aria-busy="true" aria-label="Завантаження сховища даних">
            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
              {[1, 2, 3, 4].map((i) => (
                <div key={i} className="h-28 bg-white border border-slate-200 rounded-xl animate-pulse" />
              ))}
            </div>
            <div className="h-72 bg-white border border-slate-200 rounded-xl animate-pulse" />
          </div>
        ) : (
          <>
            {activeSection === 'analytics' && <AnalyticsView warehouse={warehouse} />}
            {activeSection === 'pipeline' && (
              <PipelineView
                warehouse={warehouse}
                onRunBatch={handleRunBatch}
                onReset={handleReset}
                isBusy={isBusy}
              />
            )}
          </>
        )}
      </main>

      {/* Quiet Footer */}
      <footer className="border-t border-slate-200 bg-white mt-12 no-print">
        <div className="max-w-7xl mx-auto px-6 py-4 flex flex-col sm:flex-row items-center justify-between gap-2 text-xs text-slate-500">
          <span>Лабораторна робота №3 · Варіант 8: Транспортна аналітика міста</span>
          <span>Apache Spark (PySpark) · PostgreSQL (Staging / ODS / DWH)</span>
        </div>
      </footer>
    </div>
  );
}
