import { useMemo, useState } from 'react';
import { Check, Copy, Download, FileCode2 } from 'lucide-react';
import type { LabFileItem } from '../types';

interface CodeExplorerViewProps {
  files: LabFileItem[];
}

export function CodeExplorerView({ files }: CodeExplorerViewProps) {
  const [selectedPath, setSelectedPath] = useState<string>(
    files[0]?.path ?? 'sql/01_create_schemas_and_tables.sql'
  );
  const [copiedPath, setCopiedPath] = useState<string | null>(null);

  const grouped = useMemo(() => {
    const groups = new Map<string, LabFileItem[]>();
    for (const file of files) {
      const list = groups.get(file.category) ?? [];
      list.push(file);
      groups.set(file.category, list);
    }
    return Array.from(groups.entries());
  }, [files]);

  const activeFile = useMemo(
    () => files.find((f) => f.path === selectedPath) ?? files[0] ?? null,
    [files, selectedPath]
  );

  const handleCopy = async () => {
    if (!activeFile) return;
    await navigator.clipboard.writeText(activeFile.content);
    setCopiedPath(activeFile.path);
    setTimeout(() => setCopiedPath(null), 1800);
  };

  const handleDownloadSingle = () => {
    if (!activeFile) return;
    const blob = new Blob([activeFile.content], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = activeFile.name;
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2 pb-3 border-b border-slate-200">
        <div>
          <h1 className="text-xl font-bold text-slate-900">
            Вихідний код проєкту (PostgreSQL + PySpark + Airflow)
          </h1>
          <p className="text-sm text-slate-600 mt-0.5">
            Повний набір скриптів, SQL-схем, YAML-конфігурації та сирих CSV/JSON даних Варіанту 8
          </p>
        </div>
        <span className="text-xs font-mono text-slate-500">
          Файлів у пакеті: {files.length}
        </span>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
        {/* File Tree Sidebar */}
        <aside className="lg:col-span-4 bg-white border border-slate-200 rounded-xl p-4 space-y-5">
          {grouped.map(([category, items]) => (
            <div key={category}>
              <div className="text-xs font-semibold text-slate-500 px-2 mb-1.5">
                {category}
              </div>
              <div className="space-y-0.5">
                {items.map((item) => {
                  const active = item.path === activeFile?.path;
                  return (
                    <button
                      key={item.path}
                      type="button"
                      onClick={() => setSelectedPath(item.path)}
                      className={`w-full flex items-center gap-2 px-2.5 py-2 text-left text-xs rounded-lg transition-colors cursor-pointer ${
                        active
                          ? 'bg-blue-50 text-blue-800 font-semibold'
                          : 'text-slate-700 hover:bg-slate-50'
                      }`}
                    >
                      <FileCode2 className="w-3.5 h-3.5 shrink-0 opacity-70" />
                      <span className="font-mono truncate">{item.path}</span>
                    </button>
                  );
                })}
              </div>
            </div>
          ))}
        </aside>

        {/* Code Content Panel */}
        <section className="lg:col-span-8 bg-white border border-slate-200 rounded-xl overflow-hidden">
          {activeFile ? (
            <>
              <div className="px-5 py-3 border-b border-slate-200 bg-slate-50 flex flex-wrap items-center justify-between gap-3">
                <div>
                  <div className="text-sm font-mono font-semibold text-slate-900">
                    {activeFile.path}
                  </div>
                  <div className="text-xs text-slate-500">
                    {activeFile.category} · {activeFile.content.split('\n').length} рядків
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    onClick={handleCopy}
                    className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium text-slate-700 bg-white border border-slate-200 hover:bg-slate-100 rounded-lg transition-colors whitespace-nowrap cursor-pointer"
                  >
                    {copiedPath === activeFile.path ? (
                      <>
                        <Check className="w-3.5 h-3.5 text-emerald-600" />
                        Скопійовано
                      </>
                    ) : (
                      <>
                        <Copy className="w-3.5 h-3.5" />
                        Копіювати
                      </>
                    )}
                  </button>
                  <button
                    type="button"
                    onClick={handleDownloadSingle}
                    className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium text-white bg-slate-900 hover:bg-slate-800 rounded-lg transition-colors whitespace-nowrap cursor-pointer"
                  >
                    <Download className="w-3.5 h-3.5" />
                    Завантажити файл
                  </button>
                </div>
              </div>

              <div className="max-h-[680px] overflow-auto bg-slate-950 text-slate-100 p-5 text-xs font-mono leading-relaxed">
                <pre className="whitespace-pre">{activeFile.content}</pre>
              </div>
            </>
          ) : (
            <div className="p-10 text-center text-sm text-slate-500">
              Оберіть файл зі списку ліворуч для перегляду коду.
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
