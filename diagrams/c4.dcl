workspace "Recommendation Feed Platform" "C4 architecture of a personalized product feed based on the supplied Docker Compose" {

    !identifiers flat
    !impliedRelationships false

    model {
        shopper = person "Пользователь" "Смотрит ленту предложений фильмов и запрашивает новые рекомендации"
        service_client = softwareSystem "Клиент онлайн кинотеатра" "Пользовательский интерфейс пользователя" 
        service_film_player = softwareSystem "Сервис воспроизведения фильмов" "Отдает видеодорожку запрошенного фильма" 
        platform = softwareSystem "Платформа рекомендаций" "Генерирует выдачу для ленты рекомендаций" {

            ui = container "Interface" "Показывает карточки, принимает user_id и запросы Ещё" "FastAPI, HTML, JavaScript"

            kafka = container "Kafka" "Брокер сообщений между сервисами всей системы" "Apache Kafka" {
                tags "Message Broker"
            }

            kafkaSetup = container "Kafka Setup" "Одноразово создаёт Kafka topics" "Bash, Kafka CLI"
            zk = container "ZooKeeper" "Координация Kafka в конфигурации проекта" "ZooKeeper"
            kafkaUI = container "Kafka UI" "Просмотр и отладка топиков" "Kafka UI"

            rec = container "Rec Service" "Обрабатывает user_id, получает историю и запускает EASE inference" "Python, NumPy, SciPy" {
                requestConsumer = component "Request Consumer" "Получает recommendation.requests и request_id" "confluent-kafka"
                historyReader = component "History Reader" "Читает историю исключений пользователя" "redis-py"
                modelResolver = component "Model Updater" "Читает latest.txt и загружает model_<version>.pkl" "Python, pickle"
                ease = component "EASE Inference" "Создаёт кандидатов по истории пользователя" "NumPy, SciPy"
                filter = component "Candidate Filter" "Исключает товары из истории и выбирает top-N" "Python, NumPy"
                rawPublisher = component "Raw Recs Publisher" "Публикует recommendation.raw с request_id, items, scores" "confluent-kafka"
                showsPublisher = component "Shows Publisher" "Публикует logs.shows для регистрации выданных товаров" "confluent-kafka"
            }

            showsPrepare = container "Shows Prepare" "Дополняет item_id названиями из каталога и возвращает результат" "Python, psycopg2, Kafka"
            showsLogger = container "Shows Logger" "Обрабатывает logs.shows, обновляет историю; запись в PostgreSQL предполагается" "Python, Kafka, Redis"

            redisStore = container "Redis" "История показов с временным окном 60 дней" "Redis, Sorted Set" {
                tags "Database"
            }
            postgres = container "PostgreSQL" "Справочник items, исторические interactions и журналы событий" "PostgreSQL 15" {
                tags "Database"
            }

            csv = container "CSV datasets" "Исходные items.csv и interactions.csv в ./data" "CSV files" {
                tags "Data Store"
            }
            loader = container "Data Loader" "Инициализирует таблицы и обучающий набор из CSV" "Python, pandas, psycopg2"
            trainData = container "Training Data" "Общие parquet-файлы и срез окна обучения" "Docker volume: training_data" {
                tags "Data Store"
            }
            airflow = container "Airflow" "Оркестрирует дневной сдвиг окна, препроцессинг, обучение и публикацию EASE" "Apache Airflow, Python"
            registry = container "Model Registry" "Хранилище версий модели и файла latest.txt с указанием на текущую прод версию" "Docker volume: model_registry" {
                tags "Data Store"
            }

            prometheus = container "Prometheus" "Собирает опубликованные метрики" "Prometheus"
            grafana = container "Grafana" "Дашборды и мониторинг" "Grafana"
            nodeExporter = container "Node Exporter" "Метрики ОС и хоста" "Prometheus Node Exporter"
        }

        shopper -> service_client "Запрашивает предложения фильмов для просмотра"
        service_client -> platform "Запрашивает выдачу фильмов для пользователя"
        service_client -> service_film_player "Воспроизводит фильм"
    
        service_client -> kafka "Публикует запросы на рекомендации" "Kafka"
        kafka -> service_client "Передаёт обработанные ответы" "Kafka"
        kafka -> rec "Передает запросы" "Kafka"
        rec -> redisStore "Читает историю пользователя" "Redis protocol"
        rec -> registry "Загружает текущую модель" "Shared volume"
        rec -> kafka "Публикует сырую выдачу рекомендаций и логи" "Kafka"
        kafka -> showsPrepare "Передаёт сырую выдачу рекомендаций" "Kafka"
        showsPrepare -> postgres "Получает данные по item_id" "SQL"
        showsPrepare -> kafka "Публикует готовую выдачу" "Kafka"
        kafka -> showsLogger "Передаёт логи выдач рекомендаций" "Kafka"
        showsLogger -> redisStore "Записывает историю показов" "Redis"
        showsLogger -> postgres "Сохраняет логи показов в БД" "SQL"

        csv -> loader "Поставляет исходные CSV" "Mounted files"
        loader -> postgres "Загружает items и interactions" "SQL / COPY"
        loader -> trainData "Создаёт временной указатель окна обучающей выборки" "Parquet"
        airflow -> postgres "Читает дневные батчи и training_state" "SQL"
        airflow -> trainData "Сдвигает окно, читает и сохраняет parquet" "Parquet"
        airflow -> registry "Публикует модель EASE и latest.txt" "Shared volume"

        kafkaSetup -> kafka "Создаёт топики при старте" "Kafka CLI"
        kafka -> zk "Использует для координации" "ZooKeeper protocol"
        kafkaUI -> kafka "Читает метаданные и сообщения" "Kafka"
        grafana -> prometheus "Запрашивает time-series для дашбордов" "PromQL"
        prometheus -> nodeExporter "Собирает системные метрики" "HTTP /metrics"
        prometheus -> rec "Опционально собирает /metrics, если exporter запущен" "HTTP /metrics"

        kafka -> requestConsumer "Передаёт request_id и user_id" "Kafka"
        requestConsumer -> historyReader "Запрашивает историю пользователя"
        historyReader -> redisStore "Читает историю прошлых интеракций" "Redis"
        requestConsumer -> modelResolver "Запрашивает актуальную версию модели"
        modelResolver -> registry "Читает веса модели и latest.txt" "Shared volume"
        historyReader -> ease "Передаёт user history"
        modelResolver -> ease "Передаёт обученную модель EASE"
        ease -> filter "Передаёт кандидатов и scores"
        filter -> rawPublisher "Передаёт итоговые item_id и scores"
        filter -> showsPublisher "Передаёт выданные item_id"
        rawPublisher -> kafka "Публикует сырую выдачу рекомендаций" "Kafka"
        showsPublisher -> kafka "Публикует логи выдачи" "Kafka"

        local = deploymentEnvironment "Local" {
            deploymentNode "Docker Host" "Хост с Docker Compose" "Docker" {
                deploymentNode "Compose: rec-service network" "Приложения и инфраструктура" "Docker Compose" {
                    containerInstance ui
                    containerInstance kafka
                    containerInstance kafkaSetup
                    containerInstance zk
                    containerInstance kafkaUI
                    containerInstance rec
                    containerInstance showsPrepare
                    containerInstance showsLogger
                    containerInstance redisStore
                    containerInstance postgres
                    containerInstance loader
                    containerInstance airflow
                    containerInstance prometheus
                    containerInstance grafana
                    containerInstance nodeExporter
                }
                deploymentNode "Mounted files / named volumes" "Persistent storage" "Docker volumes" {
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

        container platform "C2_OnlineFeed" "Online выдача товара и запись истории" {
            include service_client kafka rec showsPrepare showsLogger redisStore postgres registry
            autoLayout lr
        }

        container platform "C2_Retraining" "ETL, скользящее окно, обучение и публикация моделей" {
            include csv loader postgres trainData airflow registry rec
            autoLayout lr
        }

      

        component rec "C3_RecComponents" "Компоненты Rec Service" {
            include *
            
        }

        deployment platform "Local" "Deployment_Docker" "Развёртывание в Docker Compose" {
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
