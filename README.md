Практична робота 16.2 Варіант 1

## Що є в проєкті
- **IoT-симулятор** 10 контейнерів, які відправляють телеметрію через **MQTT**.
- **Backend на FastAPI** з REST API, JWT-аутентифікацією, role-based доступом, rate limiting та WebSocket.
- **Frontend dashboard** з картою Leaflet, кольорами заповненості, маршрутом та сповіщеннями.
- **Аналітика**: просте прогнозування заповнення на 24h / 48h / week, а також детекція аномалій.
- **Оптимізація маршруту**: greedy nearest-neighbor для демонстрації ідеї TSP.

## Структура
- `backend/main.py` — API, WebSocket, безпека, обробка MQTT
- `iot/simulator.py` — симуляція розумних контейнерів
- `frontend/index.html` — dashboard
- `tests/test_logic.py` — прості тести логіки
- `ARCHITECTURE.md` — опис архітектури
- `ETHICS.md` — етика, privacy impact assessment

## Швидкий запуск
### 1. Запусти MQTT-брокер
```bash
docker compose up -d
```

### 2. Створи віртуальне середовище
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r backend/requirements.txt
```

### 3. Запусти backend
```bash
uvicorn backend.main:app --reload
```

Після цього відкрий у браузері:
```text
http://127.0.0.1:8000
```

### 4. Запусти симулятор у другому терміналі
```bash
source .venv/bin/activate
python iot/simulator.py
```

## Тестові акаунти
- `admin / admin123`
- `driver / driver123`
- `citizen / citizen123`

## Основні API-маршрути
- `POST /api/auth/login`
- `GET /api/containers`
- `PATCH /api/containers/{id}`
- `GET /api/analytics/summary`
- `GET /api/analytics/predictions/{id}`
- `GET /api/routes/optimized`
- `WS /ws/dashboard`