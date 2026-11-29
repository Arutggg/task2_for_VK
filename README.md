# Практическая №2, вариант 5: единая платформа данных

Газарян Арутюн, VK Education.

Одна архитектура, в которой собраны все четыре темы второй части курса:

1. CDC → SCD Type 2 → Lakehouse: история изменений справочника клиентов;
2. Streaming vs Batch: поток кликов без потерь и без дублей;
3. RAG + векторная БД: поиск ответов по регламентам компании;
4. Feature Store: одинаковые признаки для обучения и для инференса.

Подробное описание решений, результаты запусков и выводы лежат в [отчет.md](отчет.md). Схема: [architecture.drawio](architecture.drawio) (исходник) и [architecture.png](architecture.png).

![architecture](architecture.png)

## Стек

| Компонент | Зачем |
|---|---|
| PostgreSQL 16 | операционная БД (источник), `wal_level=logical` |
| Debezium 2.7 (Kafka Connect) | CDC: читает WAL и отправляет изменения в Kafka |
| Kafka 3.8 (KRaft, без ZooKeeper) | шина событий: топики `src.public.customers` и `clicks` |
| Spark 3.5 Structured Streaming | микробатч-обработка: SCD2 и поток кликов |
| MinIO | S3-хранилище для Lakehouse |
| Iceberg REST catalog | каталог Iceberg-таблиц |
| Trino 476 | SQL над Iceberg: запросы на дату, суточный отчёт, признаки |
| Qdrant 1.12 | векторная БД для RAG (HNSW + BM25) |
| Redis 7 | online store для признаков |

## Структура репозитория

```
├── architecture.drawio        схема (исходник)
├── architecture.png           схема картинкой
├── отчет.md                   отчёт по форме
├── docker-compose.yml         весь стек
├── infra/
│   ├── postgres/init.sql      таблица customers, публикация для Debezium
│   ├── connect/register-postgres.json   конфиг CDC-коннектора
│   └── trino/                 каталог Iceberg и настройки JVM
├── spark/jobs/
│   ├── submit.sh              общий запуск spark-submit с Iceberg и Kafka
│   ├── cdc_scd2.py            Kafka (Debezium) → SCD Type 2 в Iceberg
│   └── events_stream.py       клики → bronze + агрегаты по минутам
├── apps/
│   ├── producer/producer.py   генератор кликов (с дублями и опозданиями)
│   ├── rag/                   ingestion, chunking, embedding, поиск, оценка
│   └── features/              offline store (Iceberg) → online store (Redis)
├── sql/                       запрос на дату, суточный отчёт, расчёт признаков
└── docs/outputs/              вывод реальных запусков (docker ps, таблицы)
```

## Как запустить

Нужен Docker Desktop, под Docker лучше выделить не меньше 6 ГБ памяти. Стек облегчён под ноутбук: Spark работает в local-режиме, у Trino куча 1 ГБ. Всё вместе занимает около 4 ГБ.

**1. Поднять стек**

```bash
docker compose up -d
```

При первом запуске сервис `spark-deps` скачивает Maven-пакеты (Iceberg, Kafka) и завершается. После него стартуют два Spark-джоба. Первый раз это занимает несколько минут.

**2. Зарегистрировать CDC-коннектор**

```bash
curl -X POST -H "Content-Type: application/json" \
     --data @infra/connect/register-postgres.json http://localhost:8083/connectors
```

Проверка (должно быть `RUNNING`):

```bash
curl -s http://localhost:8083/connectors/pg-customers-cdc/status
```

**3. Поменять данные в источнике и посмотреть историю**

```bash
docker compose exec pg-source psql -U app -d shop -c "UPDATE customers SET city='Новосибирск' WHERE customer_id=1;"
docker compose exec pg-source psql -U app -d shop -c "UPDATE customers SET status='blocked' WHERE customer_id=2;"
docker compose exec pg-source psql -U app -d shop -c "DELETE FROM customers WHERE customer_id=4;"
```

Секунд через 15-30 изменения появятся в SCD2-таблице:

```bash
docker compose exec trino trino --execute "SELECT * FROM iceberg.dim.customers_scd2 ORDER BY customer_id, valid_from"
```

**4. Поток событий и суточный отчёт**

Генератор кликов (`producer`) запускается сам вместе со стеком.

```bash
docker compose exec trino trino --execute "SELECT count(*), count(DISTINCT event_id) FROM iceberg.raw.events"
docker compose exec -T trino trino < sql/daily_report.sql
```

Агрегаты по минутам (`iceberg.mart.events_1min`) появляются примерно через 10 минут после старта: окно закрывается, когда через него проходит watermark.

**5. Feature Store**

```bash
docker compose --profile jobs run --rm features
docker compose exec redis redis-cli HGETALL features:user:1
```

**6. RAG**

```bash
docker compose --profile jobs run --rm rag-ingest
```

Скрипт загружает документы из `apps/rag/docs`, режет их на чанки, считает эмбеддинги, кладёт всё в Qdrant, прогоняет тестовые вопросы (hit@3) и печатает готовый промпт для LLM. При первом запуске скачивается модель эмбеддингов, около 220 МБ.

**7. Остановить**

```bash
docker compose down -v
```

## Порты

| Сервис | Адрес |
|---|---|
| Kafka Connect REST | http://localhost:8083 |
| Trino UI | http://localhost:8080 |
| MinIO консоль | http://localhost:19001 (admin / password) |
| Iceberg REST | http://localhost:8181 |
| Qdrant UI | http://localhost:6333/dashboard |
| PostgreSQL | localhost:5432 (app / app, БД shop) |
| Kafka (с хоста) | localhost:29092 |
| Redis | localhost:6379 |

## Как это работает коротко

- **CDC → SCD2.** Debezium читает WAL Postgres и пишет события `c/u/d/r` с полями before/after в Kafka. Spark раз в 15 секунд забирает пачку, сортирует изменения каждого клиента по LSN и строит цепочку версий. Потом делает два MERGE в Iceberg: закрывает старую версию и вставляет новую. Если батч переиграется после падения, дублей не будет.
- **Поток кликов (Kappa).** Все события пишутся в `raw.events` как есть, поэтому ничего не теряется. Параллельно второй запрос считает агрегаты по минутам по времени события, с watermark 10 минут и удалением дублей по `event_id`. Точный суточный отчёт считается батчем из `raw.events`, дедуп через `row_number()`.
- **RAG.** Документ режется по разделам, к каждому чанку добавляются заголовки. Считаются два вектора: dense (multilingual MiniLM) и sparse (BM25). Поиск гибридный, результаты объединяются через RRF. LLM не поднимается, по условию это вне зоны DE.
- **Feature Store.** Признаки считаются одним SQL (`sql/features_offline.sql`) из `raw.events` и SCD2-справочника на дату признака (point-in-time). Результат лежит в Iceberg (offline), последняя версия копируется в Redis (online).

## Что не поднято

Airflow, Grafana, обучение модели, сервис инференса, streaming-признаки и сама LLM есть только на схеме, они обведены пунктиром. Почему так, написано в отчёте, раздел 4.

## Если что-то не запускается

- **Порт занят.** Поменять левую часть в `ports:` в `docker-compose.yml`. Например, консоль MinIO у меня уже вынесена на 19001.
- **Spark падает с `unresolved dependency`.** Сломался кэш Maven. Помогает так: `docker compose down`, `docker volume rm p2v5_ivy`, потом снова `docker compose up -d`.
- **`minio/minio` не скачивается.** Официальные образы убрали с Docker Hub, поэтому в compose стоит `bitnamilegacy/minio`.
