# Data-Streaming-Data-Engineering-e2e

A work-in-progress streaming pipeline that pulls random user profiles from a public API and publishes them to Kafka, orchestrated by Airflow.

## Architecture
```
randomuser.me API -> Airflow DAG (daily) -> Kafka topic `user_data`
                                            |-- Schema Registry
                                            `-- Control Center (monitoring UI)
```
- `dags/kafka_stream.py`: the Airflow DAG that fetches a user, formats it and produces a JSON message
- `docker-compose.yaml`: ZooKeeper, Kafka broker, Schema Registry and Confluent Control Center. The Airflow, Postgres, Spark and Cassandra services are present but commented out
- `script/entrypoint.sh`: Airflow container start-up script

## How to run
```bash
docker compose up -d        # starts Kafka, Schema Registry, Control Center
```
Control Center is then available on the port set in `docker-compose.yaml`.

## Status
Work in progress. The Kafka stack is defined; the DAG is a first draft and does not run yet.
- [ ] Fix the DAG: import typos (`datatime`, `defauly_args`), missing `uuid` import, and use the `PythonOperator` from `airflow.operators.python`
- [ ] Enable the Airflow, Spark and Cassandra services and connect them
- [ ] Add a Spark streaming job that consumes `user_data` and writes to Cassandra
- [ ] Remove the committed `__pycache__` file
