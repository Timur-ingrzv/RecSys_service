# Лента рекомендаций: FastAPI + Kafka

## Требования
- Docker Desktop / Docker Engine с Docker Compose v2
- Свободный порт `8000`

## Запуск
Из папки проекта:

```bash
docker compose up --build -d
```

Дождитесь запуска контейнеров:

```bash
docker compose ps
docker compose logs -f web rec-worker
```

Откройте **http://localhost:8000**. Введите любой `user_id` (например, `user_123`) и нажмите «Посмотреть предложения». Появятся 10 карточек. Кнопка «Ещё» добавляет следующие 10.

Остановка:

```bash
docker compose down
```

## Протокол Kafka

**Topic:** `recommendation.requests`

```json
{"request_id":"uuid", "user_id":"user_123", "cursor":null, "limit":10}
```

**Topic:** `recommendation.responses`

```json
{"request_id":"uuid", "items":[{"id":"item-1", "name":"Название товара"}], "next_cursor":"10"}
```

`request_id` связывает ответ с запросом. `cursor` определяет следующую страницу, `null` означает первую страницу или конец ленты (в ответе).

## Подключение реального Rec Service

Замените `worker/main.py` на consumer, который принимает сообщения из `recommendation.requests`, получает кандидатов из EASE, фильтрует историю, ранжирует и публикует ответы в `recommendation.responses` с тем же `request_id`. Интерфейс менять не требуется.

Демо-worker возвращает 100 детерминированно перемешанных товаров для каждого user_id; ML-модели и Redis здесь пока нет.

## Ограничения прототипа

- Для локальной демонстрации запустите **один** экземпляр `web`. Его Kafka response consumer имеет уникальную consumer group, а `pending` запросы хранятся в памяти. Для production нужен маршрутизируемый reply topic/instance ID или внешний request state.
- При перезапуске web ожидающие запросы теряются.
- `cursor` — простой offset только в mock worker. Для production используйте непрозрачный токен и состояние выдачи в Redis.
- История взаимодействий и `impression` events пока не реализованы.
- Kafka настроена без аутентификации и TLS только для локальной разработки.
