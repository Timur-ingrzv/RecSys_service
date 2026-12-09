workspace "Recommendation Feed Platform" "C4 architecture of a personalized movie feed, including daily feature store computation" {

    !identifiers flat
    !impliedRelationships false

    model {
        shopper = person "Пользователь" "Запрашивает рекомендации, открывает карточки и добавляет фильмы в избранное"
        service_client = softwareSystem "Клиент онлайн кинотеатра" "Пользовательский клиент кинотеатра"
        service_film_player = softwareSystem "Сервис воспроизведения фильмов" "Воспроизводит выбранный фильм"

        platform = softwareSystem "Платформа рекомендаций" "Формирует рекомендации, собирает обратную связь, рассчитывает признаки и переобучает EASE" {
            ui = container "Interface" "Лента, запросы на показ фильмов и страница статистики" "FastAPI, HTML, JavaScript"

            kafka = container "Kafka" "Шина запросов, ответов и пользовательских событий" "Apache Kafka" {
                tags "Message Broker"
            }
            kafkaSetup = container "Kafka Setup" "Однократно создаёт необходимые топики" "Bash, Kafka CLI"
            zk = container "ZooKeeper" "Координация Kafka в текущей конфигурации" "ZooKeeper"
            kafkaUI = container "Kafka UI" "Просмотр Kafka-топиков и сообщений" "Kafka UI"

            rec = container "Rec Service" "Формирует рекомендации EASE или по популярности и публикует показы label=0" "Python, NumPy, SciPy" {
                requestConsumer = component "Request Consumer" "Получает recommendation.requests и request_id" "confluent-kafka"
                historyReader = component "History Reader" "Читает историю взаимодействий пользователя" "redis-py"
                modelResolver = component "Model Updater" "Читает latest.txt и загружает model_<version>.pkl" "Python, pickle"
                ease = component "EASE Inference" "Формирует рекомендации на основе истории" "NumPy, SciPy"
                popularity = component "Popularity Fallback" "Рекомендации из Redis при короткой истории" "Redis, Python"
                filter = component "Candidate Filter" "Исключает просмотренные товары и выбирает top-N" "Python, NumPy"
                rawPublisher = component "Raw Recs Publisher" "Отправляет recommendation.raw с request_id, items, scores" "confluent-kafka"
                showsPublisher = component "Shows Publisher" "Отправляет события показов label=0 в logs.shows" "confluent-kafka"
            }

            showsPrepare = container "Shows Prepare" "Добавляет названия фильмов из items и публикует готовую выдачу" "Python, psycopg2, Kafka"
            showsLogger = container "Shows Logger" "Обрабатывает показы label=0, клики label=1, избранное label=2; сохраняет события и историю" "Python, Kafka, Redis, psycopg2"

            redisStore = container "Redis" "История взаимодействий и популярные фильмы для fallback" "Redis, Sorted Set" {
                tags "Database"
            }
            postgres = container "PostgreSQL" "Таблицы items, interactions, rec_logs, training_state; физический экземпляр БД" "PostgreSQL" {
                tags "Database"
            }
            featureStore = container "Feature Store" "Собранные витрины фичей из interactions по дням" {
                tags "Data Store"
            }

            csv = container "CSV datasets" "Исходные items.csv и interactions.csv" "CSV files" {
                tags "Data Store"
            }
            loader = container "Data Loader" "Загружает справочник и исторические interactions (label=1), создаёт начальный обучающий срез" "Python, pandas, psycopg2"
            trainData = container "Training Data" "Обучающие Parquet, дневные батчи и скользящее окно" "Docker volume: training_data" {
                tags "Data Store"
            }
            airflow = container "Airflow" "Оркестрирует поступление данных, переобучение EASE, DQ и ежедневный расчёт признаков" "Apache Airflow, Python" {
                supplyDag = component "Supply Batch DAG" "Имитирует поступление дневных взаимодействий" "Airflow TaskFlow"
                retrainDag = component "Retrain EASE DAG" "Сдвигает обучающее окно, обучает и публикует EASE" "Airflow TaskFlow"
                dqDag = component "Data Quality DAG" "Проверяет train/test и публикует отчёт" "Airflow TaskFlow"
                featureDag = component "Daily Interaction Features DAG" "Создаёт таблицы, рассчитывает и валидирует признаки на дату feature_date" "Airflow TaskFlow, SQL"
                featureBuilder = component "Feature Builder" "Агрегирует interactions по item_id, user_id и паре user_id/item_id для окон 7 и 30 дней; last_watch_dt < feature_date" "PostgreSQL SQL"
                featureValidator = component "Feature Validator" "Проверяет полученные признаки и диапазоны значений" "Python, SQL"
            }
            registry = container "Model Registry" "Версии EASE и latest.txt, указывающий текущую модель" "Docker volume: model_registry" {
                tags "Data Store"
            }

            prometheus = container "Prometheus" "Собирает опубликованные метрики" "Prometheus"
            grafana = container "Grafana" "Дашборды и мониторинг" "Grafana"
            nodeExporter = container "Node Exporter" "Метрики ОС и хоста" "Prometheus Node Exporter"
        }

        shopper -> service_client "Запрашивает рекомендации и взаимодействует с фильмами"
        service_client -> platform "Использует платформу рекомендаций"
        service_client -> ui "Открывает ленту, кликает и добавляет в избранное" "HTTP"
        service_client -> service_film_player "Запускает просмотр выбранного фильма" "HTTP"

        ui -> kafka "Публикует запросы на рекомендации" "Kafka"
        kafka -> ui "Отдаёт обработанные ответы" "Kafka"
        ui -> postgres "Читает события для страницы статистики" "SQL"

        kafka -> rec "Передаёт запросы" "Kafka"
        rec -> redisStore "Читает историю пользователя" "Redis"
        rec -> registry "Загружает текущую версию EASE" "Shared volume"
        rec -> kafka "Публикует сырую выдачу рекомендаций и логи" "Kafka"
        kafka -> showsPrepare "Передаёт сырую выдачу рекомендаций" "Kafka"
        showsPrepare -> postgres "Получает данные по item_id" "SQL"
        showsPrepare -> kafka "Публикует готовую выдачу" "Kafka"
        kafka -> showsLogger "Передаёт логи событий с ленты" "Kafka"
        showsLogger -> redisStore "Записывает историю взаимодействий" "Redis"
        showsLogger -> postgres "Сохраняет события в БД" "SQL"

        csv -> loader "Предоставляет исходные CSV" "Mounted files"
        loader -> postgres "Загружает items и interactions" "SQL / COPY"
        loader -> trainData "Создаёт указатель окна обуч. выборки" "Parquet"
        airflow -> postgres "Читает дневные батчи" "SQL"
        airflow -> trainData "Читает обучающие Parquet" "Parquet"
        airflow -> registry "Публикует модель EASE и latest.txt" "Shared volume"
        airflow -> featureStore "Ежедневно формирует признаки" "SQL"

        supplyDag -> postgres "Добавляет исторические дневные батчи" "SQL"
        retrainDag -> postgres "Читает training_state и interactions" "SQL"
        retrainDag -> trainData "Обновляет обучающее окно" "Parquet"
        retrainDag -> registry "Публикует модель после обучения" "Shared volume"
        dqDag -> trainData "Проверяет train/test" "Parquet"
        featureDag -> featureBuilder "Запускает SQL-агрегацию за 7/30 дней"
        featureBuilder -> postgres "Читает interactions с label=0/1/2" "SQL"
        featureBuilder -> featureStore "Сохраняет фичи для item, user, user-item" "SQL"
        featureDag -> featureValidator "Запускает проверку построенных фич"
        featureValidator -> featureStore "Валидирует снимок feature_date" "SQL"

        kafkaSetup -> kafka "Создаёт топики" "Kafka CLI"
        kafka -> zk "Координация брокера" "ZooKeeper protocol"
        kafkaUI -> kafka "Просматривает топики" "Kafka"
        grafana -> prometheus "Запрашивает метрики" "PromQL"
        prometheus -> nodeExporter "Собирает метрики хоста" "HTTP /metrics"
        prometheus -> rec "Собирает метрики сервиса" "HTTP /metrics"

        kafka -> requestConsumer "Передаёт request_id и user_id" "Kafka"
        requestConsumer -> historyReader "Запрашивает историю"
        historyReader -> redisStore "Читает историю" "Redis"
        requestConsumer -> modelResolver "Проверяет актуальную версию модели"
        modelResolver -> registry "Загружает веса и энкодеры" "Shared volume"
        historyReader -> ease "Передаёт user history"
        modelResolver -> ease "Передаёт модель EASE"
        historyReader -> popularity "Передаёт короткую историю"
        popularity -> redisStore "Читает default/recs" "Redis"
        ease -> filter "Передаёт item scores"
        filter -> rawPublisher "Передаёт item_id и scores"
        filter -> showsPublisher "Передаёт выдачу label=0"
        popularity -> rawPublisher "Передаёт fallback-кандидатов"
        popularity -> showsPublisher "Передаёт fallback-показы"
        rawPublisher -> kafka "Публикует recommendation.raw" "Kafka"
        showsPublisher -> kafka "Публикует logs.shows" "Kafka"

        local = deploymentEnvironment "Local" {
            deploymentNode "Docker Host" "Хост с Docker Compose" "Docker" {
                deploymentNode "Compose: rec-service network" "Сервисы проекта" "Docker Compose" {
                    containerInstance ui
                    containerInstance kafka
                    containerInstance kafkaSetup
                    containerInstance zk
                    containerInstance kafkaUI
                    containerInstance rec
                    containerInstance showsPrepare
                    containerInstance showsLogger
                    deploymentNode "database: PostgreSQL" "Один DB-контейнер; Feature Store размещён в его таблицах, отдельного контейнера нет" "PostgreSQL" {
                        containerInstance postgres
                        containerInstance featureStore
                    }
                    containerInstance loader
                    containerInstance airflow
                    containerInstance redisStore
                    containerInstance prometheus
                    containerInstance grafana
                    containerInstance nodeExporter
                }
                deploymentNode "Mounted files / named volumes" "Файлы и постоянные тома" "Docker volumes" {
                    containerInstance csv
                    containerInstance trainData
                    containerInstance registry
                }
            }
        }
    }

    views {
        systemContext platform "C1_Context" "Система персональных рекомендаций и её пользователи" {
            include * shopper service_film_player
            autoLayout lr
        }

        container platform "C2_OnlineFeed" "Online-рекомендации, клики, избранное и журналирование" {
            include service_client ui kafka rec showsPrepare showsLogger redisStore postgres registry
            autoLayout lr
        }

        container platform "C2_Retraining" "ETL, переобучение EASE и формирование Feature Store" {
            include csv loader postgres trainData airflow registry rec featureStore
            autoLayout lr
        }

        component rec "C3_RecComponents" "Компоненты Rec Service" {
            include *
            autoLayout lr
        }

        component airflow "C3_AirflowPipelines" "Внутри Airflow: переобучение, Data Quality и создание Feature Store" {
            include *
            autoLayout lr
        }

        deployment platform "Local" "Deployment_Docker" "Развёртывание в Docker Compose, Feature Store внутри PostgreSQL" {
            include *
            autoLayout tb
        }

        styles {
            element "Person" {
                shape Person
                background #1C4E80
                color #FFFFFF
            }
            element "Software System" {
                background #2366A8
                color #FFFFFF
            }
            element "Container" {
                background #387CB8
                color #FFFFFF
            }
            element "Component" {
                background #5890C0
                color #FFFFFF
            }
            element "Database" {
                shape Cylinder
                background #327F66
                color #FFFFFF
            }
            element "Data Store" {
                shape Cylinder
                background #6A778B
                color #FFFFFF
            }
            element "Message Broker" {
                shape Pipe
                background #8E5CA5
                color #FFFFFF
            }
        }
    }
}
