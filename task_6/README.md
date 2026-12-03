# Smart Warehouse

```bash
cd task_6
docker compose up --build -d
```

Инициализация автоматически создаёт Kafka topics, применяет CQL-миграции и регистрирует обе Avro-схемы. Первое поднятие трёх нод Cassandra занимает несколько минут.

| Компонент | Адрес |
|---|---|
| WMS: `POST /events` | http://localhost:8087 |
| Consumer: `/health`, `/metrics` | http://localhost:8086 |
| Schema Registry | http://localhost:8088 |
| Prometheus | http://localhost:9096 |
| Grafana, `admin` / `admin` | http://localhost:3006/d/warehouse |

Порт Grafana можно задать: `GRAFANA_PORT=3000 docker compose up -d`. По умолчанию используется 3006 для совместного запуска с предыдущими заданиями.

```bash
curl -fsS localhost:8087/events -H 'Content-Type: application/json' -d \
'{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
```

Producer дополняет отсутствующие `event_id` и `timestamp` в UTC. `schema_version` выбирает версию Avro, по умолчанию V1. `zone_id` у перемещения — исходная зона, `to_zone_id` — целевая. Пересчёт использует `counted_quantity`. Заказ содержит `order_id` и `items` с `product_id`, `zone_id`, `quantity`; завершение — только `order_id`. Прикладную валидацию выполняет consumer, поэтому событие с отрицательным количеством можно отправить для проверки DLQ.

## Модель Cassandra

| Таблица | Partition key | Clustering key | Запрос |
|---|---|---|---|
| `inventory_by_product_zone` | `product_id` | `zone_id` | Остаток SKU в зоне; все зоны SKU |
| `inventory_by_product` | `product_id` | — | Общие доступный остаток и резерв SKU |
| `inventory_by_zone` | `zone_id` | `product_id` | Все товары зоны |
| `orders` | `order_id` | — | Статус и позиции заказа |
| `processed_events` | `event_id` | — | Проверка дубликата |
| `event_inflight` | `slot` | — | Восстановление незавершённой записи, используется слот 0 |

Денормализованные представления позволяют выполнить запросы без JOIN и `ALLOW FILTERING`. Кластеризация по зоне или SKU группирует все строки соответствующего запроса в одной партиции. Агрегаты хранятся отдельно, без сканирования зон. `supplier_id` добавляется миграцией 002 в оба представления остатков по зонам.

## Обработка

Один экземпляр consumer группы `warehouse-state-consumer` последовательно обрабатывает три партиции `warehouse-events`. Read-modify-write и слот восстановления рассчитаны на один экземпляр: запускать несколько consumer одновременно нельзя.

Перед изменениями сохраняется план с абсолютными значениями и фиксированным Cassandra write timestamp. Остатки, агрегаты, заказ и отметка `processed_events` записываются одним LOGGED BATCH. После сбоя незавершённый план повторяется до следующего события с прежним write timestamp. Повторный `event_id` проверяется по `processed_events` и пропускается, количество не удваивается.

LOGGED BATCH обеспечивает атомарное завершение всех записей, но Cassandra не даёт изоляции чтений между разными партициями: во время выполнения batch внешнее чтение может увидеть промежуточный результат. Следующее событие обрабатывается после успешного завершения batch.

Событие игнорируется целиком, если его `timestamp` не больше `last_event_at` хотя бы одной затронутой позиции или заказа. Для заказа проверяются все позиции. Старые дельты не применяются, как в примере ТЗ; timestamp должен содержать часовой пояс. Остатки и резерв не могут становиться отрицательными.

Автокоммит и автоматическое сохранение offset выключены. Синхронный commit выполняется после успешной записи в Cassandra либо подтверждённой публикации ошибочного события в `warehouse-events-dlq`. Ошибки инфраструктуры повторяются без commit. DLQ содержит событие, исходные Avro-байты в base64, причину, код, время ошибки, topic, partition и offset.

Для данных используются `NetworkTopologyStrategy`, `dc1: 3`, запись и чтение `QUORUM`. При RF=3 достаточно двух реплик; пересечение кворумов чтения и записи нужно для чтения актуальных остатков перед изменением. `ONE` быстрее и доступнее, но может прочитать устаревшие данные. `ALL` требует все три реплики и недоступен при остановке одной ноды.

Consumer экспортирует требуемые метрики. Producer отдельно читает broker high watermark и committed offsets той же группы, не вступая в неё; это сохраняет измерение lag при остановленном consumer. Dashboard использует эту копию lag. Алерт `ConsumerLagHigh` срабатывает при суммарном lag больше 5 в течение 15 секунд и доступен в Prometheus `/alerts`.

## Schema evolution

Схемы `schemas/event-v1.avsc` и `schemas/event-v2.avsc` используют один subject `warehouse-events-value` со стратегией `BACKWARD`. V2 добавляет `supplier_id: ["null", "string"]` с `default: null`. Инициализатор проверяет совместимость V2 перед регистрацией. В Kafka используется Confluent framing: magic byte, schema ID, Avro payload. Consumer получает writer schema по ID; явная ветка V1 устанавливает `supplier_id=None`, V2 читает переданное поле. Значение записывается в Cassandra.

Чтобы добавить следующую версию:

1. Создать новый `.avsc`, сохранив имя record и существующие поля; новым полям назначить default.
2. При необходимости добавить CQL-миграцию и её идемпотентное применение в `migrate`.
3. Проверить новую схему через `POST /compatibility/subjects/warehouse-events-value/versions/latest` с JSON `{"schema":"<схема строкой>"}`; требуется `is_compatible: true`.
4. Зарегистрировать её через `POST /subjects/warehouse-events-value/versions` с тем же JSON.
5. Добавить новую версию в `register_schemas`, `writer`, `encode`, явную ветку `decode` и запись новых полей в `Store.plan`, сохранив поддержку старых схем.
6. Пересобрать сервисы и отправить события старой и новой версий; проверить Cassandra и версии subject в Registry.

Пошаговое воспроизведение восьми сценариев: [DEFENSE.md](DEFENSE.md).
