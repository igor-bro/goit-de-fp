# Фінальний проєкт

Стенд локальний: MySQL, Kafka, Spark і Airflow у Docker. Дані `athlete_bio` та `athlete_event_results` завантажуються з FTP у базу `olympic_dataset`. Логін і пароль беруться з `.env`.

## Запуск

З теки `goit-de-fp`:

```bash
copy .env.example .env
docker compose up -d --build
docker compose logs -f mysql-load
```

`mysql-load` має завершитися без помилки. Перший запуск довгий: образ збирається, потім у MySQL заливаються обидва CSV.

Стримінг:

```bash
docker compose --profile tools run --rm app streaming/01_events_to_kafka.py
docker compose --profile tools run --rm app streaming/02_streaming_pipeline.py
docker compose --profile tools run --rm app streaming/03_print_topic.py
```

`01` пише результати в топік `athlete_event_results`. `02` рахує середні зріст і вагу та записує їх у топік `athlete_avg_stats` і в таблицю `olympic_dataset.athlete_avg_stats`. `03` друкує повідомлення вихідного топіка.

Airflow: http://localhost:8080, логін `airflow`, пароль `airflow`. DAG `kushneruk_fp_datalake` запускає три Spark-кроки через `SparkSubmitOperator` і з'єднання `spark_default` з master `local[*]`. Теки `data`, `bronze`, `silver` і `gold` лежать у проєкті, його бачить і Airflow, і Spark.

MySQL з комп'ютера: хост `localhost`, порт `3306`, користувач і пароль з `.env`. Усередині контейнерів хост називається `mysql`, брокер `kafka:9092`.

Зупинка: `docker compose down`.
