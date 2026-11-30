"""
Генератор тестових гетерогенних даних (CSV + JSON) для Варіанту 8:
"Транспортна аналітика міста".
Включає реалістичні "брудні" записи (дублікати, невірні формати дат,
від'ємні значення пасажирів, різний регістр типів транспорту) для перевірки ETL-очищення.
"""
import csv
import json
import os
import random
from datetime import datetime, timedelta

RAW_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
os.makedirs(RAW_DIR, exist_ok=True)

ROUTES = [
    (1, "M1", "Святошин — Лісова (Червона лінія)", "Metro", 22.7, 8.00),
    (2, "M2", "Героїв Дніпра — Теремки (Синя лінія)", "Metro", 20.9, 8.00),
    (3, "T3", "Ст. Кільцева дорога — Ст. Старовокзальна", "Tram", 10.4, 8.00),
    (4, "TB18", "Майдан Незалежності — вул. Сошенка", "Trolleybus", 13.8, 8.00),
    (5, "A24", "Музей історії України — Залізничний вокзал", "Bus", 8.2, 12.00),
    (6, "A114", "вул. Милославська — Залізничний вокзал", "Bus", 19.5, 15.00),
    (7, "TB38", "Національний музей історії — ст. м. Деміївська", "Trolleybus", 9.6, 8.00),
    (8, "T14", "Контрактова площа — просп. Відрадний", "Tram", 14.2, 8.00),
]

STOPS = [
    (101, "Залізничний вокзал Центральний", "Солом'янський", 50.4408, 30.4894, True),
    (102, "Майдан Незалежності", "Шевченківський", 50.4501, 30.5234, True),
    (103, "Контрактова площа", "Подільський", 50.4648, 30.5174, True),
    (104, "Ст. м. Либідська", "Голосіївський", 50.4132, 30.5245, True),
    (105, "вул. Милославська", "Деснянський", 50.5295, 30.6142, False),
    (106, "просп. Відрадний", "Солом'янський", 50.4310, 30.4220, False),
    (107, "Ст. м. Святошин", "Святошинський", 50.4576, 30.3886, True),
    (108, "Ст. м. Лісова", "Деснянський", 50.4644, 30.6448, True),
]

VEHICLES = [
    (201, "MT-104", 1, "metro", 950, 64.00, 2018),
    (202, "MT-209", 2, "METRO ", 920, 62.50, 2019),
    (203, "TR-308", 3, " tram", 240, 22.80, 2021),
    (204, "TB-1812", 4, "Trolleybus", 110, 19.20, 2020),
    (205, "BS-2405", 5, "bus", 85, 28.50, 2022),
    (206, "BS-1149", 6, "Bus ", 105, 31.00, 2023),
    (207, "TB-3803", 7, "trolleybus", 100, 18.90, 2019),
    (208, "TR-1411", 8, "TRAM", 190, 22.10, 2020),
]


def generate_batch(batch_date_str: str = "2026-11-29") -> None:
    random.seed(42)
    base_date = datetime.strptime(batch_date_str, "%Y-%m-%d")

    # 1. routes.csv (включно з 1 дублікатом та брудними пробілами)
    routes_path = os.path.join(RAW_DIR, "routes.csv")
    with open(routes_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["route_id", "route_code", "route_name", "transport_type", "distance_km", "base_fare", "is_active"])
        for r in ROUTES:
            writer.writerow([r[0], r[1], r[2], r[3].lower() if r[0] % 2 == 0 else r[3], r[4], r[5], "true"])
        # Навмисний дублікат для перевірки дедуплікації
        writer.writerow([1, "M1", "Святошин — Лісова (Червона лінія)", "  METRO ", 22.7, 8.00, "true"])

    # 2. stops.json
    stops_path = os.path.join(RAW_DIR, "stops.json")
    stops_payload = [
        {
            "stop_id": s[0],
            "stop_name": s[1],
            "district": s[2],
            "latitude": s[3],
            "longitude": s[4],
            "has_shelter": s[5],
        }
        for s in STOPS
    ]
    with open(stops_path, "w", encoding="utf-8") as f:
        json.dump(stops_payload, f, ensure_ascii=False, indent=2)

    # 3. vehicles.csv
    vehicles_path = os.path.join(RAW_DIR, "vehicles.csv")
    with open(vehicles_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["vehicle_id", "fleet_number", "route_id", "transport_type", "capacity", "cost_per_km", "manufacture_year"])
        for v in VEHICLES:
            writer.writerow(v)

    # 4. rides.json + 5. tickets.csv
    rides = []
    tickets = []
    ride_id_seq = 10001
    ticket_id_seq = 50001

    for route_id, code, _, ttype, dist_km, base_fare in ROUTES:
        vehicle = next(v for v in VEHICLES if v[2] == route_id)
        capacity = vehicle[4]
        for hour in range(6, 23):
            # Імітація ранкового (8-9) та вечірнього (17-19) піку
            if hour in (8, 9, 17, 18):
                load_ratio = random.uniform(0.75, 0.96)
                trips_in_hour = 3
            elif hour in (7, 10, 16, 19):
                load_ratio = random.uniform(0.50, 0.72)
                trips_in_hour = 2
            else:
                load_ratio = random.uniform(0.20, 0.45)
                trips_in_hour = 2

            for trip_idx in range(trips_in_hour):
                dep = base_date.replace(hour=hour, minute=trip_idx * 18 + random.randint(0, 5), second=0)
                duration_min = int(dist_km * (1.8 if ttype == "Metro" else 3.1))
                arr = dep + timedelta(minutes=duration_min)
                passengers = max(8, int(capacity * load_ratio * random.uniform(0.88, 1.05)))

                # Змішаний формат дати на кожному 10-му записі для демонстрації нормалізації
                dep_str = dep.strftime("%d.%m.%Y %H:%M") if ride_id_seq % 10 == 0 else dep.strftime("%Y-%m-%d %H:%M:%S")

                rides.append({
                    "ride_id": ride_id_seq,
                    "route_id": route_id,
                    "vehicle_id": vehicle[0],
                    "start_stop_id": STOPS[route_id % len(STOPS)][0],
                    "end_stop_id": STOPS[(route_id + 3) % len(STOPS)][0],
                    "departure_time": dep_str,
                    "arrival_time": arr.strftime("%Y-%m-%d %H:%M:%S"),
                    "passenger_count": passengers,
                    "ride_date": batch_date_str,
                })

                # Продані квитки на рейс (враховуючи пільговиків ~12% без оплати або знижені тарифи)
                paid_passengers = int(passengers * random.uniform(0.84, 0.95))
                fare_multiplier = random.choice([1.0, 1.0, 1.0, 0.5])
                tickets.append({
                    "ticket_id": ticket_id_seq,
                    "ride_id": ride_id_seq,
                    "route_id": route_id,
                    "stop_id": STOPS[route_id % len(STOPS)][0],
                    "fare_type": "student" if fare_multiplier == 0.5 else "contactless",
                    "amount": round(paid_passengers * base_fare * fare_multiplier, 2),
                    "currency": "UAH",
                    "purchased_at": dep.strftime("%Y-%m-%d %H:%M:%S"),
                })
                ticket_id_seq += 1
                ride_id_seq += 1

    # Додаємо 2 навмисно некоректні записи для перевірки фільтрації аномалій
    rides.append({
        "ride_id": 99991,
        "route_id": 5,
        "vehicle_id": 205,
        "start_stop_id": 101,
        "end_stop_id": 102,
        "departure_time": f"{batch_date_str} 12:00:00",
        "arrival_time": f"{batch_date_str} 12:25:00",
        "passenger_count": -14,
        "ride_date": batch_date_str,
    })
    rides.append({
        "ride_id": 10001,  # дублікат першого рейсу
        "route_id": 1,
        "vehicle_id": 201,
        "start_stop_id": 102,
        "end_stop_id": 105,
        "departure_time": f"{batch_date_str} 06:00:00",
        "arrival_time": f"{batch_date_str} 06:40:00",
        "passenger_count": 300,
        "ride_date": batch_date_str,
    })

    rides_path = os.path.join(RAW_DIR, "rides.json")
    with open(rides_path, "w", encoding="utf-8") as f:
        json.dump(rides, f, ensure_ascii=False, indent=2)

    tickets_path = os.path.join(RAW_DIR, "tickets.csv")
    with open(tickets_path, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["ticket_id", "ride_id", "route_id", "stop_id", "fare_type", "amount", "currency", "purchased_at"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(tickets)

    print(f"Згенеровано тестові набори даних у {RAW_DIR} для batch_date={batch_date_str}")


if __name__ == "__main__":
    generate_batch()
