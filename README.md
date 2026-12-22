# Back to Basics #1: AI-generated Async Python + SQLite Trap

Воспроизводимый бенчмарк к статье для конкурса Хабра × Yandex SourceCraft **«Сезон Back to Basics»**.

Показывает, как аккуратный с виду асинхронный сервис на Python + SQLite, написанный в стиле ИИ-ассистента, деградирует до **4,2 RPS** с фризом `asyncio` event loop на **14,4 секунды**, и как 4 фундаментальных исправления последовательно поднимают его до **302,2 RPS** (и **551,9 RPS** в sustained-режиме):

1. Вынос синхронного SQLite + CPU-подписи в ограниченный `ThreadPoolExecutor` (лаг event loop: `14 419,7 мс -> 5,9 мс`).
2. Перевод SQLite в `WAL` + `busy_timeout` + батчинг записей в `BEGIN IMMEDIATE` (ошибки блокировок: `15 -> 0`, запись: `94,4×`).
3. Устранение N+1 через пакетный `WHERE order_id IN (...)` (`21 -> 2` SQL-запроса на вызов).
4. Составной B-Tree индекс `(tenant_id, status, created_at DESC)` и индекс на FK (`EXPLAIN QUERY PLAN`: `SCAN + TEMP B-TREE -> SEARCH USING INDEX`).

## Запуск в одну команду

Внешние зависимости для бенчмарка не требуются (только стандартная библиотека Python 3.11+):

```bash
python3 bench.py
```

Скрипт сам сгенерирует базу на 120 000 заказов и ~360 000 товарных позиций, прогонит все 5 этапов и сохранит сырые метрики в `results.json`.

## Клонирование и воспроизведение / Clone & reproduce

```bash
git clone https://github.com/Quixyl-eng/ai-async-sql-trap.git
cd ai-async-sql-trap
python3 bench.py
```

- Нужен только Python 3.11+ (стандартная библиотека: `asyncio`, `sqlite3`).
- Скрипт создаёт `bench.db` рядом с собой и перезаписывает `results.json` свежими замерами.
- Графики статьи лежат в `charts/` (`chart_01.png` … `chart_04.png`) и построены по сохранённому `results.json`.
- Абсолютные значения RPS и задержек зависят от CPU и загрузки машины; соотношения между этапами и планы `EXPLAIN QUERY PLAN` воспроизводятся стабильно.

---

*English:* clone the repo and run `python3 bench.py` (Python 3.11+, stdlib only). Raw metrics are written to `results.json`; article charts are in `charts/`.
