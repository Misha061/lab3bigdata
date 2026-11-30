import { Download, Printer } from 'lucide-react';
import type { WarehouseState } from '../types';

interface ProtocolViewProps {
  warehouse: WarehouseState;
}

const CONTROL_QUESTIONS: { q: string; a: string }[] = [
  {
    q: '1. У чому полягає сутність процесу ETL і яку роль відіграє кожен із його етапів у побудові сховищ даних?',
    a: 'ETL (Extract, Transform, Load) — це цикл підготовки даних для аналітичних сховищ. На етапі Extract дані вилучаються з гетерогенних джерел (CSV, JSON, реляційні БД, API) у сирий шар staging без втрати первинної структури. На етапі Transform виконується очищення, дедуплікація, приведення типів, нормалізація довідників та агрегація за бізнес-правилами (наприклад, розрахунок прибутковості й пікових годин маршрутів). На етапі Load підготовлені дані завантажуються у цільове сховище (ODS та DWH за схемою «зірка») атомарними операціями upsert/SCD.',
  },
  {
    q: '2. Які переваги має використання Apache Spark порівняно з традиційними інструментами оброблення даних, такими як Hadoop MapReduce, під час реалізації ETL-процесів?',
    a: 'Apache Spark виконує обчислення в оперативній пам’яті кластера на базі RDD/DataFrame, уникаючи запису проміжних результатів на диск після кожної map/reduce ітерації. Це забезпечує прискорення ітеративних трансформацій у десятки разів, надає високорівневий декларативний API (Spark SQL/DataFrame) та автоматично оптимізує плани виконання через Catalyst Optimizer.',
  },
  {
    q: '3. Які компоненти входять до екосистеми Apache Spark і які з них найбільш доцільно використовувати для виконання завдань ETL?',
    a: 'До екосистеми входять Spark Core (розподілене виконання), Spark SQL (DataFrame/Dataset API та SQL-запити — основний інструмент для пакетного ETL), Spark Structured Streaming (мікробатчева обробка потоків з Kafka у реальному часі), MLlib (машинне навчання) та GraphX (графові обчислення). Для ETL-завдань найчастіше використовують Spark SQL разом із DataFrame API та Structured Streaming.',
  },
  {
    q: '4. У чому полягає різниця між структурованими, напівструктурованими та неструктурованими даними, і як Spark дозволяє працювати з кожним із цих типів?',
    a: 'Структуровані дані мають жорстку табличну схему (PostgreSQL через JDBC, Parquet, ORC). Напівструктуровані мають гнучку ієрархічну структуру з тегами/ключами (JSON, XML, JSONB у staging), які Spark розбирає функцією from_json() за визначеною StructType-схемою. Неструктуровані дані (текстові логи, сирий текст, медіа) обробляються через spark.read.text() / RDD-трансформації або UDF-парсери.',
  },
  {
    q: '5. Як можна реалізувати завантаження даних із PostgreSQL у Spark і навпаки? Які бібліотеки або драйвери при цьому використовуються?',
    a: 'Взаємодія між Spark та PostgreSQL здійснюється через JDBC-протокол із використанням JDBC-драйвера (postgresql-<version>.jar, параметр --jars або spark.jars). Для читання застосовується spark.read.jdbc(url, table, properties), а для запису — df.write.jdbc(url, table, mode, properties). Для атомарних upsert-операцій дані пишуть у тимчасову таблицю *_tmp, після чого через psycopg2/SQLAlchemy у Python виконують SQL INSERT ... ON CONFLICT DO UPDATE.',
  },
  {
    q: '6. Які основні методи очищення даних підтримує PySpark і як вони застосовуються у процесі трансформації?',
    a: 'У pyspark.sql.functions та DataFrame API реалізовані: видалення пропусків (dropna / filter(col().isNotNull())), заповнення значень за замовчуванням (fillna), усунення дублікатів (dropDuplicates([keys])), нормалізація рядків (trim, lower, initcap, regexp_replace), парсинг і уніфікація дат через coalesce(to_timestamp(...)) з кількома форматами, а також фільтрація аномалій (наприклад, від’ємної кількості пасажирів).',
  },
  {
    q: '7. Як у Spark реалізується оптимізація запитів і виконання обчислень, та яку роль у цьому відіграє Catalyst Optimizer?',
    a: 'Catalyst Optimizer будує логічний план операцій DataFrame/SQL, застосовує правила оптимізації (predicate pushdown у PostgreSQL/Parquet, projection pruning, злиття фільтрів, переупорядкування join) і формує оптимальний фізичний план для рушія Tungsten (генерація байткоду, керування пам’яттю off-heap). Також використовуються broadcast() join для малих таблиць вимірів і cache() для повторно використовуваних DataFrame.',
  },
  {
    q: '8. Які формати файлів найефективніше використовувати для зберігання результатів ETL-процесів і чому формати Parquet або ORC вважаються оптимальними для аналітичних завдань?',
    a: 'Найефективнішими є колонкові формати Parquet та ORC (або транзакційний Delta Lake поверх Parquet). Вони зберігають дані по стовпцях, що дає високий ступінь стискання (Snappy/ZSTD), дозволяє читати лише потрібні для OLAP-запиту колонки (column pruning) і підтримує статистику мін/макс значень у блоках (data skipping) разом із партиціонуванням за датою.',
  },
  {
    q: '9. Яким чином можна забезпечити інкрементальне оновлення даних у процесах ETL, реалізованих засобами Apache Spark?',
    a: 'Інкрементальне оновлення забезпечується передачею параметра batch_date / watermark (відбір у staging лише нових записів за датою або ingested_at > last_run), записом у тимчасові таблиці *_tmp та виконанням ідемпотентного SQL MERGE / INSERT ... ON CONFLICT у PostgreSQL. Для історії змін вимірів (dim_route, dim_vehicle) застосовується SCD Type 2 з полями effective_from, effective_to, is_current.',
  },
  {
    q: '10. У чому полягають основні підходи до тестування, моніторингу та відлагодження ETL-процесів у середовищі Spark, і які інструменти можуть у цьому допомогти?',
    a: 'Основні підходи: юніт-тестування трансформацій на малих локальних DataFrame (pytest + chispa), контроль якості даних (перевірка кількості рядків до/після, дублікатів, діапазонів значень), аудит-журнал у PostgreSQL (таблиця audit.etl_runs зі статусами та лічильниками помилок), профілювання DAG і стадій у Spark Web UI (порт 4040) та оркестрація з retry/алертами в Apache Airflow.',
  },
];

export function ProtocolView({ warehouse }: ProtocolViewProps) {
  const latestDate = warehouse.batchDates[warehouse.batchDates.length - 1] ?? '2026-11-29';
  const latestKpi = warehouse.transportKpi.filter((k) => k.kpi_date === latestDate);

  const handleDownloadMarkdown = () => {
    const lines = [
      '# Протокол лабораторної роботи №3',
      '## Тема: Застосування Apache Spark для вирішення завдань ETL',
      '## Варіант 8: Транспортна аналітика міста',
      '',
      '### 1. Мета роботи',
      'Ознайомлення з теоретичними положеннями та набуття практичних навичок із використання Apache Spark (PySpark) та PostgreSQL для побудови сховища даних громадського транспорту, очищення даних, розрахунку ключових KPI (середня кількість пасажирів на маршрутах, прибутковість ліній, час пікових навантажень) у таблиці `dwh.transport_kpi` та організації періодичного batch-оновлення.',
      '',
      '### 2. Модель даних сховища',
      '- Шар `staging`: `routes_raw`, `stops_raw`, `vehicles_raw`, `rides_raw`, `tickets_raw` (JSONB payload).',
      '- Шар `ods`: `routes`, `stops`, `vehicles`, `rides`, `tickets` (очищені нормалізовані таблиці з обмеженнями цілісності).',
      '- Шар `dwh`: `dim_date`, `dim_route` (SCD Type 2), `dim_stop`, `dim_vehicle` (SCD Type 2), `fact_rides`, `transport_kpi`.',
      '- Шар `audit`: `etl_runs` для фіксації якості даних.',
      '',
      `### 3. Результати розрахунку dwh.transport_kpi (дата партії: ${latestDate})`,
      '| Код | Маршрут | Тип | Рейсів | Сер. пас./рейс | Прибуток (UAH) | Пікова година |',
      '| --- | --- | --- | ---: | ---: | ---: | --- |',
      ...latestKpi.map(
        (r) =>
          `| ${r.route_code} | ${r.route_name} | ${r.transport_type} | ${r.total_rides} | ${r.avg_passengers_per_ride.toFixed(1)} | ${r.net_profit.toFixed(2)} | ${r.peak_hour_label} |`
      ),
      '',
      '### 4. Відповіді на контрольні питання',
      ...CONTROL_QUESTIONS.flatMap((item) => [`**${item.q}**`, item.a, '']),
    ];

    const blob = new Blob([lines.join('\n')], { type: 'text/markdown;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'protocol_lab3_var8.md';
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <div className="space-y-8 max-w-5xl mx-auto">
      {/* Header & Export Actions */}
      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4 pb-5 border-b border-slate-200">
        <div>
          <div className="text-xs font-medium text-slate-500">
            Лабораторна робота №3 · Варіант 8 · Звітний документ
          </div>
          <h1 className="text-2xl font-bold text-slate-900 mt-1">
            Протокол виконання: Транспортна аналітика міста
          </h1>
        </div>
        <div className="flex items-center gap-2 no-print">
          <button
            type="button"
            onClick={handleDownloadMarkdown}
            className="inline-flex items-center gap-2 px-3.5 py-2 text-xs font-medium text-slate-700 bg-white border border-slate-200 hover:bg-slate-50 rounded-lg transition-colors whitespace-nowrap cursor-pointer"
          >
            <Download className="w-3.5 h-3.5" />
            Експорт у Markdown
          </button>
          <button
            type="button"
            onClick={() => window.print()}
            className="inline-flex items-center gap-2 px-3.5 py-2 text-xs font-medium text-white bg-slate-900 hover:bg-slate-800 rounded-lg transition-colors whitespace-nowrap cursor-pointer"
          >
            <Printer className="w-3.5 h-3.5" />
            Друк / Зберегти PDF
          </button>
        </div>
      </div>

      {/* Section 1: Objective & Task */}
      <section className="bg-white border border-slate-200 rounded-xl p-6 space-y-3">
        <h2 className="text-lg font-semibold text-slate-900">1. Мета та постановка задачі (Варіант 8)</h2>
        <p className="text-sm text-slate-700 leading-relaxed">
          Метою роботи є практична реалізація повного ETL-пайплайна засобами Apache Spark (PySpark) та PostgreSQL для аналітики роботи громадського транспорту міста. Сховище даних охоплює п’ять базових сутностей (<code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">routes</code>, <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">stops</code>, <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">vehicles</code>, <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">rides</code>, <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">tickets</code>), побудованих за тришаровою архітектурою: <span className="font-medium">Staging (JSONB) → ODS (нормалізовані таблиці) → DWH (схема «зірка» + вітрина <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">transport_kpi</code>)</span>.
        </p>
      </section>

      {/* Section 2: Star Schema SVG Diagram */}
      <section className="bg-white border border-slate-200 rounded-xl p-6 space-y-4">
        <div>
          <h2 className="text-lg font-semibold text-slate-900">2. Архітектура сховища (Схема «Зірка» DWH)</h2>
          <p className="text-xs text-slate-500 mt-0.5">
            Таблиця фактів fact_rides поєднується з вимірами SCD Type 2 та формує цільову вітрину dwh.transport_kpi
          </p>
        </div>

        <div className="overflow-x-auto">
          <svg viewBox="0 0 820 300" className="w-full min-w-[680px] h-auto" role="img" aria-label="Схема зірка сховища транспорту">
            {/* Connector lines */}
            <line x1="210" y1="68" x2="315" y2="125" stroke="#94A3B8" strokeWidth="1.5" />
            <line x1="210" y1="225" x2="315" y2="175" stroke="#94A3B8" strokeWidth="1.5" />
            <line x1="610" y1="68" x2="505" y2="125" stroke="#94A3B8" strokeWidth="1.5" />
            <line x1="610" y1="225" x2="505" y2="175" stroke="#94A3B8" strokeWidth="1.5" />
            <line x1="410" y1="215" x2="410" y2="242" stroke="#1D4ED8" strokeWidth="2" strokeDasharray="4 3" />

            {/* dim_route */}
            <rect x="20" y="20" width="190" height="96" rx="8" fill="#F8FAFC" stroke="#CBD5E1" />
            <text x="32" y="42" className="fill-slate-900 text-xs font-mono font-bold">dwh.dim_route (SCD2)</text>
            <text x="32" y="60" className="fill-slate-600 text-[11px] font-mono">PK dim_route_key</text>
            <text x="32" y="76" className="fill-slate-600 text-[11px] font-mono">route_id, route_code</text>
            <text x="32" y="92" className="fill-slate-600 text-[11px] font-mono">transport_type, distance_km</text>
            <text x="32" y="106" className="fill-slate-500 text-[10px] font-mono">effective_from / is_current</text>

            {/* dim_vehicle */}
            <rect x="20" y="178" width="190" height="96" rx="8" fill="#F8FAFC" stroke="#CBD5E1" />
            <text x="32" y="200" className="fill-slate-900 text-xs font-mono font-bold">dwh.dim_vehicle (SCD2)</text>
            <text x="32" y="218" className="fill-slate-600 text-[11px] font-mono">PK dim_vehicle_key</text>
            <text x="32" y="234" className="fill-slate-600 text-[11px] font-mono">fleet_number, capacity</text>
            <text x="32" y="250" className="fill-slate-600 text-[11px] font-mono">cost_per_km</text>
            <text x="32" y="264" className="fill-slate-500 text-[10px] font-mono">effective_from / is_current</text>

            {/* fact_rides */}
            <rect x="315" y="92" width="190" height="122" rx="8" fill="#EFF6FF" stroke="#2563EB" strokeWidth="1.5" />
            <text x="327" y="114" className="fill-blue-900 text-xs font-mono font-bold">dwh.fact_rides</text>
            <text x="327" y="132" className="fill-blue-800 text-[11px] font-mono">PK fact_ride_id</text>
            <text x="327" y="148" className="fill-slate-700 text-[11px] font-mono">FK dim_date_key, dim_route_key</text>
            <text x="327" y="164" className="fill-slate-700 text-[11px] font-mono">FK dim_vehicle_key, dim_stop</text>
            <text x="327" y="180" className="fill-slate-700 text-[11px] font-mono">passenger_count, ride_hour</text>
            <text x="327" y="196" className="fill-slate-700 text-[11px] font-mono">ticket_revenue, operating_cost</text>

            {/* dim_date */}
            <rect x="610" y="20" width="190" height="96" rx="8" fill="#F8FAFC" stroke="#CBD5E1" />
            <text x="622" y="42" className="fill-slate-900 text-xs font-mono font-bold">dwh.dim_date</text>
            <text x="622" y="60" className="fill-slate-600 text-[11px] font-mono">PK dim_date_key</text>
            <text x="622" y="76" className="fill-slate-600 text-[11px] font-mono">calendar_date, year</text>
            <text x="622" y="92" className="fill-slate-600 text-[11px] font-mono">quarter, month, day</text>
            <text x="622" y="106" className="fill-slate-500 text-[10px] font-mono">weekday, is_weekend</text>

            {/* dim_stop */}
            <rect x="610" y="178" width="190" height="96" rx="8" fill="#F8FAFC" stroke="#CBD5E1" />
            <text x="622" y="200" className="fill-slate-900 text-xs font-mono font-bold">dwh.dim_stop</text>
            <text x="622" y="218" className="fill-slate-600 text-[11px] font-mono">PK dim_stop_key</text>
            <text x="622" y="234" className="fill-slate-600 text-[11px] font-mono">stop_id, stop_name</text>
            <text x="622" y="250" className="fill-slate-600 text-[11px] font-mono">district, lat, lon</text>

            {/* transport_kpi */}
            <rect x="275" y="242" width="270" height="46" rx="8" fill="#ECFDF5" stroke="#059669" strokeWidth="1.5" />
            <text x="410" y="262" textAnchor="middle" className="fill-emerald-900 text-xs font-mono font-bold">dwh.transport_kpi (Spark Batch Вітрина)</text>
            <text x="410" y="278" textAnchor="middle" className="fill-emerald-800 text-[10px] font-mono">avg_passengers · net_profit · peak_hour_label</text>
          </svg>
        </div>
      </section>

      {/* Section 3: Step-by-Step Execution Protocol */}
      <section className="bg-white border border-slate-200 rounded-xl p-6 space-y-4">
        <h2 className="text-lg font-semibold text-slate-900">3. Покроковий хід виконання роботи</h2>
        <ol className="space-y-3 text-sm text-slate-700 list-decimal pl-5">
          <li>
            <span className="font-semibold text-slate-900">Створення структури БД у PostgreSQL:</span> виконано DDL-скрипт <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">sql/01_create_schemas_and_tables.sql</code> для розгортання схем <code className="font-mono text-xs">staging</code>, <code className="font-mono text-xs">ods</code>, <code className="font-mono text-xs">dwh</code> та <code className="font-mono text-xs">audit</code>.
          </li>
          <li>
            <span className="font-semibold text-slate-900">Генерація та інгест сирих даних (Extract):</span> скриптом <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">scripts/ingest_to_staging.py</code> завантажено гетерогенні файли <code className="font-mono text-xs">routes.csv</code>, <code className="font-mono text-xs">vehicles.csv</code>, <code className="font-mono text-xs">tickets.csv</code> та <code className="font-mono text-xs">stops.json</code>, <code className="font-mono text-xs">rides.json</code> у форматі JSONB у таблиці <code className="font-mono text-xs">staging.*_raw</code>.
          </li>
          <li>
            <span className="font-semibold text-slate-900">Очищення та нормалізація у PySpark (Transform → ODS):</span> модуль <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">spark/etl_transport_ods.py</code> виконав парсинг JSON через <code className="font-mono text-xs">from_json</code>, привів змішані формати дат (<code className="font-mono text-xs">dd.MM.yyyy HH:mm</code> та <code className="font-mono text-xs">yyyy-MM-dd HH:mm:ss</code>) до єдиного timestamp, уніфікував назви типів транспорту, видалив дублікати (<code className="font-mono text-xs">dropDuplicates</code>) та відфільтрував аномалії з від’ємною кількістю пасажирів.
          </li>
          <li>
            <span className="font-semibold text-slate-900">Агрегація KPI та оновлення DWH (Load):</span> завдання <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">spark/etl_transport_dwh.py</code> застосувало <code className="font-mono text-xs">broadcast</code>-з’єднання довідників, обчислило середній пасажиропотік на маршрутах, фінансову прибутковість кожної лінії та визначило пікові години через віконну функцію <code className="font-mono text-xs">row_number()</code>. Результати атомарно завантажено у <code className="font-mono text-xs">dwh.transport_kpi</code> та архівовано в колоночний формат Parquet.
          </li>
          <li>
            <span className="font-semibold text-slate-900">Оркестрація періодичного batch-оновлення:</span> налаштовано параметризований скрипт <code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">orchestration/run_batch_etl.sh</code> (виклик <code className="font-mono text-xs">spark-submit</code> для заданої <code className="font-mono text-xs">batch_date</code> за розкладом cron) та DAG для Apache Airflow (<code className="font-mono text-xs bg-slate-100 px-1.5 py-0.5 rounded">orchestration/transport_etl_dag.py</code>).
          </li>
        </ol>

        <div className="pt-3 border-t border-slate-100 text-xs text-slate-600 font-mono tabular-nums">
          Актуальний стан аудиту: виконано {warehouse.auditRuns.length} ETL-завдань · оброблено партій: {warehouse.batchDates.join(', ')} · видалено дублікатів: {warehouse.auditRuns.reduce((s, r) => s + r.duplicates_removed, 0)} · відхилено аномалій: {warehouse.auditRuns.reduce((s, r) => s + r.errors_count, 0)}.
        </div>
      </section>

      {/* Section 4: Conclusions */}
      <section className="bg-white border border-slate-200 rounded-xl p-6 space-y-2">
        <h2 className="text-lg font-semibold text-slate-900">4. Висновки</h2>
        <p className="text-sm text-slate-700 leading-relaxed">
          У ході лабораторної роботи було спроєктовано та реалізовано масштабований ETL-пайплайн на базі Apache Spark і PostgreSQL для транспортної аналітики міста. Поєднання сирого JSONB-шару <code className="font-mono text-xs bg-slate-100 px-1 py-0.5 rounded">staging</code>, розподіленого очищення й віконних агрегацій у PySpark та атомарного SQL upsert із підтримкою SCD Type 2 у PostgreSQL забезпечило надійний розрахунок пасажиропотоку, рентабельності ліній і пікових годин у вітрині <code className="font-mono text-xs bg-slate-100 px-1 py-0.5 rounded">dwh.transport_kpi</code> з можливістю автоматизованого щоденного batch-оновлення.
        </p>
      </section>

      {/* Section 5: 10 Control Questions */}
      <section className="bg-white border border-slate-200 rounded-xl p-6 space-y-5">
        <div>
          <h2 className="text-lg font-semibold text-slate-900">5. Відповіді на контрольні питання</h2>
          <p className="text-xs text-slate-500 mt-0.5">
            Повний перелік контрольних питань із методичних вказівок (стор. 18)
          </p>
        </div>

        <div className="divide-y divide-slate-100">
          {CONTROL_QUESTIONS.map((item) => (
            <div key={item.q} className="py-4 first:pt-0 last:pb-0 space-y-1.5">
              <h3 className="text-sm font-semibold text-slate-900">{item.q}</h3>
              <p className="text-sm text-slate-700 leading-relaxed">{item.a}</p>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
