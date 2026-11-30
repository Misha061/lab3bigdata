# Детальна документація проєкту: Транспортна аналітика міста (Лабораторна робота №3, Варіант 8)

Цей документ містить вичерпний технічний опис того, як реалізовано кожен модуль проєкту, які алгоритми, SQL-конструкції, PySpark-трансформації та формули використовуються, і як відбувається взаємодія між бекендом, сховищем даних і фронтендом.

---

## 1. Загальна концепція та дворівнева реалізація

Проєкт розв’язує задачу **Варіанта 8**: створення сховища даних для аналізу роботи міського громадського транспорту (таблиці `routes`, `stops`, `vehicles`, `rides`, `tickets`), розрахунок середньої кількості пасажирів на маршрутах, прибутковості кожної лінії, часу пікових навантажень, збереження результатів у вітрину `dwh.transport_kpi` та налаштування періодичного batch-оновлення.

Реалізація складається з двох частин, що працюють на єдиних даних:

1. **Промисловий ETL-пакет (`lab_var8/`)** — SQL-схеми PostgreSQL, Python-генератор та інгестор сирих файлів, два PySpark-завдання (`etl_transport_ods.py` та `etl_transport_dwh.py`), YAML-конфігурація та оркестратори (Bash/cron і Apache Airflow DAG).
2. **Інтерактивний вебзастосунок (`server.ts` + `src/`)** — локальний сервер на Express (порт `3000`) із рушієм `TransportWarehouseEngine`, який зчитує ті самі файли з `lab_var8/data/raw/`, виконує покрокову логіку PySpark/PostgreSQL у пам’яті та відображає результати в інтерфейсі на React + Tailwind CSS.

---

## 2. Повна структура файлів

| Шлях | Призначення |
| --- | --- |
| `lab_var8/sql/01_create_schemas_and_tables.sql` | Повний DDL: схеми `staging`, `ods`, `dwh`, `audit`, індекси, ключі, перевірки `CHECK` |
| `lab_var8/sql/02_scd2_and_upsert.sql` | Транзакційний SQL-скрипт для `ON CONFLICT DO UPDATE` та історизації SCD Type 2 |
| `lab_var8/config/etl_config.yaml` | Параметри БД, JDBC-драйвер, налаштування Spark, шляхи до файлів і Parquet |
| `lab_var8/scripts/generate_test_data.py` | Генерація гетерогенних CSV/JSON-даних із навмисними помилками та дублікатами |
| `lab_var8/scripts/ingest_to_staging.py` | Етап Extract: завантаження CSV і JSON у `staging.*_raw` як `JSONB` |
| `lab_var8/spark/etl_transport_ods.py` | PySpark-завдання 1: парсинг JSONB, очищення, дедуплікація, upsert у `ods.*` |
| `lab_var8/spark/etl_transport_dwh.py` | PySpark-завдання 2: SCD2, агрегації KPI, `dwh.transport_kpi`, архів Parquet |
| `lab_var8/orchestration/run_batch_etl.sh` | Оболонка запуску `spark-submit` за датою партії (для `crontab`) |
| `lab_var8/orchestration/transport_etl_dag.py` | DAG для Apache Airflow (`ingest_staging >> spark_ods_etl >> spark_dwh_kpi`) |
| `lab_var8/data/raw/*` | Згенеровані сирі файли: `routes.csv`, `stops.json`, `vehicles.csv`, `rides.json`, `tickets.csv` |
| `server.ts` | Express-сервер, API ендпоінти (`/api/warehouse`, `/api/etl/run-batch`, `/api/etl/reset`) |
| `src/etl/engine.ts` | Рушій `TransportWarehouseEngine`: парсинг CSV/JSON, очищення, розрахунок KPI, аудит |
| `src/types.ts` | TypeScript-інтерфейси для всіх таблиць Staging, ODS, DWH та Audit |
| `src/App.tsx` | Кореневий React-компонент із навігацією та завантаженням стану сховища |
| `src/components/AnalyticsView.tsx` | Дашборд `dwh.transport_kpi`, SVG-графіки погодинного навантаження й прибутковості |
| `src/components/PipelineView.tsx` | Інтерактивний запуск batch-оновлень, лічильники шарів та інспектор таблиць |

---

## 3. Детальний розбір моделі даних (`lab_var8/sql/01_create_schemas_and_tables.sql`)

### 3.1. Шар `staging` (Сирі дані)
Кожна з 5 таблиць (`staging.routes_raw`, `staging.stops_raw`, `staging.vehicles_raw`, `staging.rides_raw`, `staging.tickets_raw`) має однакову універсальну структуру:
- `id SERIAL PRIMARY KEY` — технічний сурогатний ідентифікатор;
- `raw_id VARCHAR(100)` — первинний ідентифікатор із джерела;
- `payload JSONB NOT NULL` — повний «сирий» об’єкт у форматі JSON;
- `source VARCHAR(100)` — мітка джерела (`csv_routes`, `json_stops`, `csv_vehicles`, `json_rides`, `csv_tickets`);
- `batch_date DATE NOT NULL` — дата партії для інкрементального читання;
- `ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()` — час потрапляння в staging.

### 3.2. Шар `ods` (Operational Data Store)
Містить нормалізовані реляційні таблиці з контролем цілісності:
1. `ods.routes` (`route_id PK`, `route_code`, `route_name`, `transport_type`, `distance_km CHECK > 0`, `base_fare`, `is_active`).
2. `ods.stops` (`stop_id PK`, `stop_name`, `district`, `latitude`, `longitude`, `has_shelter`).
3. `ods.vehicles` (`vehicle_id PK`, `fleet_number UNIQUE`, `route_id FK -> ods.routes`, `transport_type`, `capacity CHECK > 0`, `cost_per_km`, `manufacture_year`).
4. `ods.rides` (`ride_id PK`, `route_id FK`, `vehicle_id FK`, `start_stop_id FK`, `end_stop_id FK`, `departure_time`, `arrival_time`, `passenger_count CHECK >= 0`, `ride_date`).
5. `ods.tickets` (`ticket_id PK`, `ride_id FK`, `route_id FK`, `stop_id FK`, `fare_type`, `amount CHECK >= 0`, `currency`, `purchased_at`).

Для прискорення джойнів та вибірок по даті створені індекси `idx_ods_rides_date`, `idx_ods_rides_route`, `idx_ods_tickets_ride`.

### 3.3. Шар `dwh` (Схема «Зірка» та вітрина `transport_kpi`)
- `dwh.dim_date` — вимір часу (`calendar_date UNIQUE`, `year`, `quarter`, `month`, `day`, `weekday`, `is_weekend`).
- `dwh.dim_stop` — вимір зупинок.
- `dwh.dim_route` та `dwh.dim_vehicle` — виміри з **SCD Type 2**: містять сурогатний ключ (`dim_route_key`, `dim_vehicle_key`), бізнес-ключ (`route_id`, `vehicle_id`), `effective_from`, `effective_to` і прапор `is_current`.
- `dwh.fact_rides` — таблиця фактів на рівні кожного рейсу з посиланнями на `dim_date_key`, `dim_route_key`, `dim_vehicle_key`, `dim_start_stop_key` та мірами `passenger_count`, `tickets_sold`, `ticket_revenue`, `operating_cost`, `ride_duration_min`, `ride_hour`.
- `dwh.transport_kpi` — агрегована вітрина Варіанта 8 з унікальним обмеженням `CONSTRAINT uq_transport_kpi_route_date UNIQUE (kpi_date, route_id)`.

### 3.4. Шар `audit`
`audit.etl_runs` зберігає телеметрію якості кожного запуску ETL (`run_id`, `job_name`, `batch_date`, `run_started`, `run_finished`, `status`, `rows_read`, `rows_processed`, `duplicates_removed`, `errors_count`, `log_text`).

---

## 4. Як працюють етапи ETL на PySpark

### 4.1. Підготовка вхідних даних (`generate_test_data.py` та `ingest_to_staging.py`)
1. Генеруються дані для **8 маршрутів** міського транспорту (2 лінії метро `M1`, `M2`; 2 трамваї `T3`, `T14`; 2 тролейбуси `TB18`, `TB38`; 2 автобуси `A24`, `A114`).
2. Для кожного маршруту генеруються рейси з **06:00 до 22:00**:
   - у ранковий (`08:00–09:00`) та вечірній (`17:00–18:00`) пік коефіцієнт завантаження `0.75–0.96` (по 3 рейси на годину);
   - у міжпікові години `0.20–0.45` (по 2 рейси на годину).
3. У дані навмисно вносяться дефекти:
   - ненормалізовані рядки типу транспорту (`"  METRO "`, `" tram"`, `"bus"`, `"Trolleybus"`);
   - **дублікат маршруту** `route_id = 1` в кінці `routes.csv`;
   - **змішаний формат дати**: на кожному 10-му рейсі час записано як `DD.MM.YYYY HH:MM` замість `YYYY-MM-DD HH:MM:SS`;
   - **аномалія** `ride_id = 99991` із `passenger_count = -14`;
   - **дублікат рейсу** `ride_id = 10001` у `rides.json`.
4. `ingest_to_staging.py` вставляє всі рядки в `staging.*_raw` як `JSONB` за допомогою `psycopg2.extras.execute_batch`.

### 4.2. Очищення й нормалізація (`etl_transport_ods.py`)
1. Читає таблиці `staging.*_raw` з фільтром `WHERE batch_date = '<дата>'` через JDBC.
2. Розбирає `payload` функцією `from_json(col("payload").cast("string"), <StructType>)`.
3. Функція `normalize_transport_type` очищає пробіли, переводить у нижній регістр і мапить значення на стандарт (`Bus`, `Trolleybus`, `Tram`, `Metro`).
4. Час рейсів (`departure_time`, `arrival_time`) парситься через `coalesce`:
   ```python
   coalesce(
       to_timestamp(col("d.departure_time"), "yyyy-MM-dd HH:mm:ss"),
       to_timestamp(col("d.departure_time"), "dd.MM.yyyy HH:mm"),
   )
   ```
5. Рядки з `passenger_count < 0`, `distance_km <= 0`, `amount < 0` або `NULL` у ключах відкидаються (`errors_count` збільшується).
6. Дублікати за бізнес-ключем видаляються через `.dropDuplicates(["<id>"])` (`duplicates_removed` збільшується).
7. Очищені DataFrame записуються в проміжні таблиці `ods.*_tmp` (`mode="overwrite"`), після чого `psycopg2` виконує ідемпотентний `INSERT INTO ods.* ... ON CONFLICT (<pk>) DO UPDATE`.

### 4.3. Побудова DWH та розрахунок KPI (`etl_transport_dwh.py`)
1. Оновлюються `dwh.dim_date`, `dwh.dim_stop` та запускаються SQL-блоки **SCD Type 2** для `dwh.dim_route` і `dwh.dim_vehicle`:
   - крок 1: `UPDATE dwh.dim_route SET is_current = FALSE, effective_to = NOW()` для записів, де змінилася назва, дистанція або базовий тариф (`IS DISTINCT FROM`);
   - крок 2: `INSERT INTO dwh.dim_route ... WHERE d.route_id IS NULL` (вставка нових маршрутів або нових версій змінених маршрутів).
2. У Spark виконується `broadcast()` join таблиць `ods.routes` і `ods.vehicles` до кешованого `ods.rides` (`rides_df.cache()`) та приєднується сума виручки з `ods.tickets`.
3. Застосовуються формули KPI Варіанта 8:
   - **Собівартість рейсу**: `operating_cost = distance_km * cost_per_km`
   - **Середній пасажиропотік на маршруті**: `avg_passengers_per_ride = avg(passenger_count)`
   - **Чистий прибуток лінії**: `net_profit = total_revenue - operating_cost`
   - **Рентабельність (маржа %)**: `profit_margin_pct = (net_profit / total_revenue) * 100`
   - **Заповнюваність (%)**: `load_factor_pct = (sum(passenger_count) / sum(capacity)) * 100`
   - **Час пікових навантажень**: агрегація по `(route_id, ride_hour)` та віконна функція:
     ```python
     hour_window = Window.partitionBy("route_id").orderBy(col("hour_passengers").desc(), col("ride_hour").asc())
     peak_hours_df = hourly_load.withColumn("rn", row_number().over(hour_window)).filter(col("rn") == 1)
     ```
4. Підсумковий DataFrame записується в `dwh.transport_kpi_tmp`, переноситься в `dwh.transport_kpi` через `ON CONFLICT (kpi_date, route_id) DO UPDATE`, і додатково зберігається в **Parquet** з партиціонуванням `.partitionBy("kpi_date")`.

### 4.4. Періодична batch-оркестрація (`lab_var8/orchestration/`)
- `run_batch_etl.sh`: приймає дату партії аргументом (або бере вчорашній день), послідовно виконує інгест і два `spark-submit`. Приклад для `crontab` на щоденний запуск о 01:30:
  `30 1 * * * /opt/lab_var8/orchestration/run_batch_etl.sh >> /var/log/transport_etl.log 2>&1`
- `transport_etl_dag.py`: Airflow DAG `city_transport_batch_etl_var8` із макросом `{{ ds }}` (дата запуску DAG), 2 автоматичними повторами (`retries: 2`) із затримкою 5 хвилин.

---

## 5. Внутрішня робота вебсервера та React-додатка

### 5.1. Рушій `TransportWarehouseEngine` (`src/etl/engine.ts`)
Цей клас повністю відтворює роботу всіх 4 шарів на TypeScript у пам’яті сервера:
- У конструкторі викликається `loadInitialBatchFromDisk('2026-11-29')`, який зчитує файли з `lab_var8/data/raw/` через власний CSV-парсер `parseCsvLine` (коректно обробляє поля в лапках) та `JSON.parse`.
- Метод `executeBatchPipeline(batchDate, raw)` виконує 3 стадії:
  1. **Extract**: формує масиви `StagingRecord` (зберігає перші зразки в `stagingSamples` і загальні лічильники в `stagingCounts`).
  2. **Transform**: валідує та дедуплікує кожну сутність через `Set` для поточної партії та `Map` для ідемпотентного upsert у `this.state.ods.*`. На початковій партії `2026-11-29` це дає рівно `duplicates_removed = 2` і `errors_count = 1`, що записується в `auditRuns`.
  3. **Load**: видаляє старі записи `transportKpi` та `hourlyLoad` за `batchDate` (ідемпотентність при повторному прогоні тієї самої дати), перераховує агрегати по маршрутах і годинах доби (`06:00–22:00`), оновлює `dwhCounts` і додає запис аудиту `etl_transport_dwh`.
- Метод `runSimulatedIncrementalBatch(batchDate, demandMultiplier, injectDirtyRows)` використовує детермінований генератор псевдовипадкових чисел (LCG на базі кодів символів дати), генерує новий набір рейсів і квитків із заданим коефіцієнтом попиту, за потреби додає 1 аномалію (`passenger_count: -9`) та 1 дублікат, і запускає `executeBatchPipeline`.

### 5.2. Express API (`server.ts`)
- `GET /api/warehouse` — віддає повний JSON-знімок `WarehouseState`.
- `POST /api/etl/run-batch` — валідує формат дати `/^\d{4}-\d{2}-\d{2}$/` і діапазон `demandMultiplier` `(0.2 .. 2.5]`, запускає `runSimulatedIncrementalBatch`, повертає оновлений стан.
- `POST /api/etl/reset` — повертає сховище до початкової партії `2026-11-29`.
- У режимі розробки використовує `createViteServer({ middlewareMode: true })`, у продакшні роздає зібрану статику з `dist/`.

### 5.3. Інтерфейс (`src/App.tsx`, `AnalyticsView.tsx`, `PipelineView.tsx`)
1. **`App.tsx`**: при монтуванні робить `GET /api/warehouse`, відображає скелетон-завантаження під час очікування, обробляє помилки запитів і перемикає дві вкладки: **«Аналітика KPI»** та **«ETL Пайплайн»**.
2. **`AnalyticsView.tsx`**:
   - Фільтрація за датою партії (`batchDates`), видом транспорту та текстовим пошуком.
   - Усі числові значення відрендерені з класом `tabular-nums` і моноширинним шрифтом `JetBrains Mono` для точного вирівнювання стовпців.
   - Погодинний SVG-графік адаптується під обраний маршрут або суму всіх маршрутів, підсвічуючи пікові години (`passengers >= maxHourlyPassengers * 0.8`).
   - Таблиця `dwh.transport_kpi` підтримує сортування по 7 колонках із напрямком `asc`/`desc`.
3. **`PipelineView.tsx`**:
   - Дозволяє вибрати нову дату (наприклад, `2026-11-30`), профіль пасажиропотоку та ін’єкцію аномалій.
   - Після натискання **«Запустити Batch»** оновлюються всі лічильники шарів і з’являються нові рядки в журналі `audit.etl_runs`, а нова дата автоматично стає доступною в селекторі на вкладці «Аналітика KPI».
