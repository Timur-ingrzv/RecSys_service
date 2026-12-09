# Лента рекомендаций фильмов

Система для показа рекомендаций фильмов для пользователя в формате бесконечной ленты.

## Бизнес-ценность

Сервис персональных рекомендаций решает проблему поиска релевантных фильмов в большом каталоге. На основе истории взаимодействий пользователя система формирует индивидуальную ленту, учитывая его интересы и исключая ранее показанные предложения.

**Ценность для бизнеса:** повышение вовлечённости пользователей, увеличение времение в сервисе за счет качественных рекомендаций, увеличение ctr рекомендаций, конверсии в покупку и среднего чека.

**Ценность для пользователя:** сокращение времени поиска интересных фильмов и получение более релевантных предложений.

## 🏗️ Архитектура

Компоненты системы:
1. **`interface`**:
    - Ручная симуляция потока запросов в ML-сервис
    - Отправляет запросы рекомендаций отдельными JSON-сообщениями в топик Kafka `recommendation.requests`.
    - Читает готовые ответы из topn товаров, записанных в топике `recommendation.responses` и отображает рекомендации пользователю.
    
2. **`rec`** (ML Service):
   - Загружает EASE-модель через ModelUpdater
   - Выполняет препроцессинг: достаёт историю пользователя из Redis за `HISTORY_DAYS=60`
   - Считает рекомендации (topn), маскирует уже просмотренные items
   - Пишет сырые рекомендации в топик `recommendation.raw`, а показы — в `logs.shows`

3. **`Kafka`**:
   - Zookeeper + Kafka брокер
   - kafka-setup: автоматически создаёт топики `recommendation.requests`, `recommendation.responses`, `recommendation.raw`, `logs.shows`
   - Kafka UI: веб-интерфейс для мониторинга сообщений (порт 8080)

4. **`database`**:
    - PostgreSQL для витрины размеченных взаимодействий (interactions), результатов скоринга и витрины фичей
    - data_loader загружает items.csv и interactions_trunc.csv в БД

5. **`redis`**:
   - Хранит историю пользователя за HISTORY_DAYS=60
   - Используется в rec для построения user-вектора и shows_logger для записи показов

6. **`shows_logger`**:
   - Читает `logs.shows`, пишет события в Redis (история пользователя) и в PostgreSQL (витрина rec_logs и interactions)

7. **`shows_prepare`**:
   - Читает recommendation.raw из Kafka, обогащает/фильтрует и пишет финальные ответы в recommendation.responses
   - Читает витрину информации об айтемах из PostgreSQL для обогащения

8. **`airflow`**
   Содержит пайплайны задач для работы сервиса:
    - `retrain_model`: 
      - Ежедневно переобучает EASE на новом окне
      - Считает NDCG на тесте
      - Если качество новой модели хуже опубликованной по NDCG, публикация не выполняется: веса сохраняются в model_\<version\>.pkl, но latest.txt не сдвигается, вызывается AirflowSkipException

    - `supply_batch`: 
      - По расписанию дописывает в витрину новый день: берёт выборку уже лежащих строк, переносит timestamp в следующий день и добавляет батч размером [N] строк
      - Наблюдения старше 3 лет из истории удаляются

    - `check_data_quality`: 
      - Запускается после переобучения.
      - Правила: пропуски, диапазон score, выбросы по score, дубликаты, низкая изменчивость признаков
      - Результаты оформляются в виде HTML отчета и сохраняются в reports/
      - В случае провала критичных проверок (score в невалидном диапазоне) задача вызывает исключение
   
   - `daily_interaction_features`:
      - По расписанию (в 1 день) читает таблицу интеракций и строит витрину фичей по окнам в 7 и 30 дней, не включая текущий день 


### Cхемы работы сервиса

#### **Context**
![alt text](diagrams/C1_Context.png)

#### **Containers/online_inference**
![alt text](diagrams/C2_OnlineFeed.png)

#### **Containers/retrain**
![alt text](diagrams/C2_Retraining.png)

#### **Components/RecInference**
![alt text](diagrams/C3_RecComponents.png)

#### **Components/Airflow**
![alt text](diagrams/C3_AirflowPipelines.png)

## Технологии

- **Python 3.11**
- **ML**: EASE, pandas, numpy
- **Kafka**: потоковая обработка данных
- **Redis**: история пользователя
- **PostgreSQL**: витрина размеченных данных, информация об айтемах и результаты рекомендаций
- **Airflow 2.10**: поставка дневных батчей, переобучение модели и проверка качества данных
- **Docker / Docker Compose**: оркестрация микросервисов
- **Prometheus**: сбор метрик с сервисов
- **Grafana**: визуализация метрик 

## 🚀 Быстрый старт

### Требования
- Docker 28.2.2
- Docker Compose 2.36.2

### Запуск
```bash
git clone https://github.com/Timur-ingrzv/ml_project.git
cd ml_project

# Сборка и запуск всех сервисов
docker compose up -d --build
```

## Настройки Kafka
```yml
Топики:
- recommendation.requests (входные запросы)
- recommendation.raw (сырые рекомендации от rec)
- recommendation.responses (финальные ответы для interface)
- logs.shows    

Репликация: 1 
Партиции: 3
```

| cервис |	URL |
| --- | -- |
| Kafka UI |	http://localhost:8080 |
|Interface UI	| http://localhost:8000 |
|Airflow	| http://localhost:8081 (admin / admin) |
|PostgreSQL	| localhost:5433, база recommendations |
|Redis	| localhost:6379 |
|Prometheus	| http://localhost:9090 |
|Grafana |	http://localhost:3000 (admin / pass) |

## Grafana

Grafana визуализирует метрики с prometheus и node-exporter

### Дашборды

Grafana визуализирует метрики из Prometheus и node-exporter

 - `Scoring service`: 

   1. Распределение скоров (по бакетам и квартили)

   2. Доля холодных пользователей и общее количество обработанных запросов

   3. Время обработки одного запроса

   4. Размер очереди Kafka с необработанными сообщениями по партициям

 - `Node exporter`:

   1. Информация о: CPU, память, сеть, диск.

   2. Информация о Postgres: распределение скоров рекомендаций по версиям модели

- `DB writer`:

   1. Доля холодных пользователей и общее количество записей

   2. Производительность: скорость и время обработки

   3. Распределение скоров и TPS с фильтрами по штату и продавцу

   4. Распределение доли фрода по категориям

   5. Связь скора и размера транзакции (scatter plot)

## *Примечание:* 

Для полной функциональности убедитесь, что:
1. Модель `model_initial.pkl` размещена в `rec/models/`
2. Файлы `data/items.csv` и `data/interactions_trunc.csv` существуют
3. Переменные .env заданы: BOOTSTRAP_SERVERS, POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_HOST, POSTGRES_PORT, TRAINING_DIR, INITIAL_WINDOW_START, INITIAL_WINDOW_END, INITIAL_NEXT_BATCH
4. Порты 8080, 8081, 8000, 9095, 5433, 6379, 9090, 3000 свободны на хосте
