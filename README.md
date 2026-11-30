# Транспортна аналітика міста (Варіант 8) — Архітектура та принцип роботи проєкту

Цей документ детально описує структуру проєкту, реалізацію ETL-пайплайна (Extract, Transform, Load) для **Лабораторної роботи №3 (Варіант 8)** на базі **Apache Spark (PySpark) + PostgreSQL**, а також принцип роботи вебзастосунку (Express + React), який відтворює роботу сховища даних в інтерактивному режимі.

---

## 1. Загальна архітектура системи

Проєкт складається з двох взаємопов’язаних частин:

1. **Пакет для PostgreSQL + Apache Spark (`lab_var8/`)** — повноцінні SQL-схеми, Python-скрипти інгесту, PySpark-завдання обробки даних, конфігурація YAML та оркестрація періодичного batch-оновлення (Bash/cron та Apache Airflow DAG).
2. **Інтерактивний вебсервіс (`server.ts` + `src/`)** — бекенд на Node.js/Express з TypeScript-рушієм `TransportWarehouseEngine`, який зчитує реальні сирі CSV/JSON-файли з `lab_var8/data/raw/`, виконує весь цикл ETL (Staging → ODS → DWH → Audit) та візуалізує вітрину `dwh.transport_kpi` у React-інтерфейсі.

```
[Генератор CSV/JSON] ─▶ lab_var8/data/raw/
                             │
        ┌────────────────────┴────────────────────┐
        ▼                                         ▼
[PySpark + PostgreSQL (lab_var8/)]     [Веб-сервіс (server.ts + engine.ts)]
  1. ingest_to_staging.py → staging.*     1. Читання CSV/JSON у staging.*_raw
  2. etl_transport_ods.py → ods.*         2. Очищення/дедуплікація → ods.*
  3. etl_transport_dwh.py → dwh.*         3. Розрахунок KPI → dwh.transport_kpi
  4. Parquet + audit.etl_runs             4. REST API → React UI (KPI + ETL)
```

---

## 2. Структура файлів проєкту

```text
.
├── server.ts                         # Express-сервер (API сховища + роздача Vite/React)
├── package.json                      # Скрипти (dev, build, start, lint) та залежності
├── .env.example                      # Шаблон змінних середовища (порт, параметри PostgreSQL)
├── src/
│   ├── etl/
│   │   └── engine.ts                 # Рушій ETL (Extract → Transform → Load + розрахунок KPI)
│   ├── types.ts                      # TypeScript-інтерфейси для шарів Staging, ODS, DWH, Audit
│   ├── App.tsx                       # Головний компонент, навігація («Аналітика KPI» / «ETL Пайплайн»)
│   └── components/
│       ├── AnalyticsView.tsx         # Дашборд dwh.transport_kpi, графіки навантаження і прибутковості
│       └── PipelineView.tsx          # Симулятор Batch ETL, інспектор шарів Staging/ODS і audit.etl_runs
└── lab_var8/                         # Скрипти лабораторної роботи (Spark + PostgreSQL)
    ├── config/etl_config.yaml        # Параметри підключення до БД, шляхи до файлів і Parquet
    ├── sql/
    │   ├── 01_create_schemas_and_tables.sql  # Повний DDL схем staging, ods, dwh, audit
    │   └── 02_scd2_and_upsert.sql            # Транзакційний Upsert і логіка SCD Type 2
    ├── scripts/
    │   ├── generate_test_data.py     # Генератор сирих CSV/JSON-даних із навмисними аномаліями
    │   └── ingest_to_staging.py      # Завантаження сирих файлів у staging.*_raw (JSONB)
    ├── spark/
    │   ├── etl_transport_ods.py      # PySpark ETL: Staging → очищення → ODS
    │   └── etl_transport_dwh.py      # PySpark ETL: ODS → DWH (SCD2, transport_kpi, Parquet)
    ├── orchestration/
    │   ├── run_batch_etl.sh          # Bash-скрипт batch-запуску spark-submit (для cron)
    │   └── transport_etl_dag.py      # Apache Airflow DAG для щоденного оновлення
    └── data/raw/                     # Згенеровані вхідні файли (CSV та JSON)
```

---

## 3. Архітектура сховища даних (PostgreSQL DDL)

У файлі `lab_var8/sql/01_create_schemas_and_tables.sql` описані 4 схеми даних:

### 3.1. Шар `staging` (сирі дані у форматі `JSONB`)
Таблиці: `staging.routes_raw`, `staging.stops_raw`, `staging.vehicles_raw`, `staging.rides_raw`, `staging.tickets_raw`.
- Кожен рядок зберігає `raw_id`, повний JSON-об’єкт у колонці `payload JSONB`, джерело (`source`), дату партії (`batch_date`) та час завантаження (`ingested_at`).
- Це дозволяє не втрачати вихідні дані навіть при зміні структури або помилках форматування на вході.

### 3.2. Шар `ods` (Operational Data Store — нормалізовані таблиці)
Таблиці: `ods.routes`, `ods.stops`, `ods.vehicles`, `ods.rides`, `ods.tickets`.
- Усі поля приведені до строгих типів (`BIGINT`, `NUMERIC`, `TIMESTAMP WITH TIME ZONE`, `DATE`, `BOOLEAN`).
- Задані зовнішні ключі (`REFERENCES ods.routes(route_id)`, `ods.vehicles(vehicle_id)`, `ods.stops(stop_id)`, `ods.rides(ride_id)`) та обмеження перевірки (`CHECK (distance_km > 0)`, `CHECK (passenger_count >= 0)`, `CHECK (amount >= 0)`).

### 3.3. Шар `dwh` (схема «зірка» та вітрина `transport_kpi`)
- **Виміри (`dim_*`)**:
  - `dwh.dim_date` — календарний довідник (рік, квартал, місяць, день тижня, прапор вихідного дня).
  - `dwh.dim_stop` — зупинки громадського транспорту, район, координати.
  - `dwh.dim_route` та `dwh.dim_vehicle` — підтримують **SCD Type 2** (Slowly Changing Dimensions) за допомогою колонок `effective_from`, `effective_to`, `is_current`. При зміні тарифу, довжини маршруту або вартості кілометра попередня версія запису закривається (`is_current = FALSE, effective_to = NOW()`), а нова вставляється з `is_current = TRUE`.
- **Таблиця фактів**: `dwh.fact_rides` — об’єднує сурогатні ключі всіх вимірів з метриками кожного рейсу (`passenger_count`, `tickets_sold`, `ticket_revenue`, `operating_cost`, `ride_duration_min`, `ride_hour`).
- **Цільова вітрина варіанта 8**: `dwh.transport_kpi` — агреговані добові KPI по кожному маршруту з унікальним ключем `(kpi_date, route_id)` для ідемпотентного оновлення.

### 3.4. Шар `audit` (контроль якості даних)
Таблиця `audit.etl_runs` фіксує кожен запуск ETL-завдання: назву (`job_name`), `batch_date`, час початку/завершення, статус (`SUCCESS` / `FAILED`), кількість зчитаних рядків (`rows_read`), оброблених (`rows_processed`), видалених дублікатів (`duplicates_removed`) та відфільтрованих аномалій (`errors_count`).

---

## 4. Етапи ETL-пайплайна в деталях

### Крок 1. Генерація тестових даних (`generate_test_data.py`)
Скрипт формує гетерогенний набір із 5 файлів у `lab_var8/data/raw/`:
- **CSV-файли**: `routes.csv` (8 маршрутів), `vehicles.csv` (8 транспортних засобів), `tickets.csv` (продані квитки по рейсах).
- **JSON-файли**: `stops.json` (8 зупинок із координатами), `rides.json` (рейси з 06:00 до 22:00 з імітацією ранкового піку 08:00–09:00 та вечірнього 17:00–18:00).

Для перевірки етапу очищення навмисно закладено «брудні» дані:
1. Різний регістр і зайві пробіли у типі транспорту (`"  METRO "`, `" tram"`, `"Bus "`).
2. Дублікат маршруту `route_id = 1` у `routes.csv` та дублікат рейсу `ride_id = 10001` у `rides.json`.
3. Змішаний формат часу відправлення: на кожному 10-му рейсі замість `YYYY-MM-DD HH:MM:SS` використано `DD.MM.YYYY HH:MM`.
4. Аномальний запис `ride_id = 99991` з від’ємною кількістю пасажирів (`passenger_count = -14`).

### Крок 2. Extract — інгест у Staging (`ingest_to_staging.py`)
Python-скрипт зчитує CSV через `csv.DictReader` та JSON через `json.load` і пакетами по 500 рядків (`psycopg2.extras.execute_batch`) вставляє їх у `staging.*_raw` у вигляді `JSONB` з міткою `batch_date`.

### Крок 3. Transform — очищення та завантаження ODS (`etl_transport_ods.py`)
PySpark-завдання підключається до PostgreSQL через JDBC-драйвер (`postgresql-42.7.3.jar`):
1. Читає з `staging.*_raw` лише записи для потрібної `batch_date`.
2. Розбирає JSON-рядок функцією `from_json(col("payload").cast("string"), schema)` із явно заданими `StructType`.
3. Нормалізує `transport_type` (`trim` + `lower` → приведення до `Bus`, `Trolleybus`, `Tram`, `Metro`).
4. Уніфікує дати через `coalesce(to_timestamp(..., "yyyy-MM-dd HH:mm:ss"), to_timestamp(..., "dd.MM.yyyy HH:mm"))`.
5. Фільтрує некоректні записи (`passenger_count >= 0`, `distance_km > 0`, `amount >= 0`, ненульові ключі).
6. Видаляє дублікати методом `dropDuplicates(["<id>"])`.
7. Записує очищені DataFrame у тимчасові таблиці `ods.*_tmp`, після чого виконує в PostgreSQL атомарний `INSERT INTO ods.* ... ON CONFLICT DO UPDATE`.
8. Записує статистику якості даних в `audit.etl_runs`.

### Крок 4. Load — розрахунок KPI та завантаження DWH (`etl_transport_dwh.py`)
1. Оновлює `dwh.dim_date`, `dwh.dim_stop` та застосовує **SCD Type 2** для `dwh.dim_route` і `dwh.dim_vehicle`.
2. Об’єднує рейси, маршрути і транспорт у Spark за допомогою `broadcast()` join для мінімізації мережевого обміну.
3. Обчислює три основні показники Варіанта 8:
   - **Середня кількість пасажирів на маршрутах**:
     $$\text{avg\_passengers\_per\_ride} = \frac{\sum \text{passenger\_count}}{\text{count}(\text{ride\_id})}$$
   - **Прибутковість кожної лінії**:
     $$\text{operating\_cost} = \sum (\text{distance\_km} \times \text{cost\_per\_km})$$
     $$\text{net\_profit} = \text{total\_revenue} - \text{operating\_cost}, \quad \text{profit\_margin\_pct} = \frac{\text{net\_profit}}{\text{total\_revenue}} \times 100\%$$
   - **Час пікових навантажень**: групування по `(route_id, ride_hour)` + віконна функція `Window.partitionBy("route_id").orderBy(desc("hour_passengers"))` + `row_number() == 1` для знаходження години з найбільшим пасажиропотоком (`peak_hour`, `peak_hour_label`, `peak_hour_passengers`).
4. Записує результат у `dwh.transport_kpi_tmp` → виконує атомарний `INSERT ... ON CONFLICT (kpi_date, route_id) DO UPDATE` у `dwh.transport_kpi`.
5. Архівує вітрину у колонковий формат **Parquet** з партиціонуванням за `kpi_date`.

### Крок 5. Періодичне batch-оновлення (`orchestration/`)
- `run_batch_etl.sh <YYYY-MM-DD>` — послідовно запускає інгест, `spark-submit etl_transport_ods.py` та `spark-submit etl_transport_dwh.py` для переданої дати партії (налаштовується через `crontab`, наприклад щодня о 01:30).
- `transport_etl_dag.py` — аналогічний конвеєр у вигляді Apache Airflow DAG (`ingest_staging >> spark_ods_etl >> spark_dwh_kpi`) з автоматичними повторами при збоях.

---

## 5. Як працює вебзастосунок (`server.ts` + `src/`)

Щоб результати лабораторної можна було одразу запустити й перевірити у браузері без ручного підняття кластера Spark, серверна частина на Express повторює всю бізнес-логіку PySpark-пайплайна на реальних файлах із `lab_var8/data/raw/`:

### 5.1. Серверна частина (`server.ts` і `src/etl/engine.ts`)
При старті сервера на порту `3000` створюється екземпляр `TransportWarehouseEngine`, який:
- Зчитує з диска `routes.csv`, `stops.json`, `vehicles.csv`, `rides.json` і `tickets.csv`.
- Виконує первинний запуск ETL для дати `2026-11-29`, очищаючи дублікати (`2`) й аномалії (`1`) та заповнюючи вітрину `transportKpi`.
- Обслуговує API-ендпоінти:
  - `GET /api/warehouse` — повертає повний стан усіх шарів (`stagingSamples`, `stagingCounts`, `ods`, `dwhCounts`, `transportKpi`, `hourlyLoad`, `auditRuns`, `batchDates`).
  - `POST /api/etl/run-batch` — приймає `{ batchDate, demandMultiplier, injectDirtyRows }`, генерує інкрементальну добову партію рейсів і квитків, проганяє її через той самий конвеєр очищення, оновлює `ods.*`, перераховує `transportKpi` та додає записи до `auditRuns`.
  - `POST /api/etl/reset` — скидає сховище до початкової партії `2026-11-29`.

### 5.2. Клієнтська частина (`src/`)
Інтерфейс складається з двох основних екранів:
1. **«Аналітика KPI» (`AnalyticsView.tsx`)**:
   - Перемикач дат партій (`batchDates`), фільтр за типом транспорту (`Усі види`, `Метро`, `Трамвай`, `Тролейбус`, `Автобус`) та пошук за кодом/назвою маршруту.
   - 4 зведені метрики: середній пасажиропотік на рейс, сумарний чистий прибуток і маржа, пікова година по місту, кількість виконаних рейсів.
   - Інтерактивний SVG-графік погодинного навантаження (`06:00–22:00`) з можливістю вибору конкретного маршруту або агрегату по всьому місту.
   - Порівняльна діаграма прибутковості ліній (виручка проти собівартості).
   - Сортована таблиця `dwh.transport_kpi` за всіма розрахованими показниками.
2. **«ETL Пайплайн» (`PipelineView.tsx`)**:
   - Форма запуску нової batch-партії з вибором дати, коефіцієнта попиту (будній день / непогода / вихідний) та опцією ін’єкції тестових аномалій.
   - Лічильники рядків по всіх 4 шарах архітектури (`Staging`, `ODS`, `DWH`, `Audit`).
   - Вкладки-інспектори для перегляду журналу `audit.etl_runs`, сирих JSONB-рядків `staging.*_raw` та очищених таблиць `ods.*`.

---

## 6. Запуск проєкту

### Запуск вебзастосунку
```bash
npm install
npm run dev
# Застосунок буде доступний на http://localhost:3000
```

### Запуск перевірки типів і продакшн-збірки
```bash
npm run lint
npm run build
NODE_ENV=production npm start
```

### Запуск PySpark-скриптів на реальному PostgreSQL
```bash
psql -U postgres -d city_transport_dwh -f lab_var8/sql/01_create_schemas_and_tables.sql
python3 lab_var8/scripts/generate_test_data.py
bash lab_var8/orchestration/run_batch_etl.sh 2026-11-29
```
