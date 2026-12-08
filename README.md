## Как запустить

```bash
docker compose up -d
```

## Проверка

```bash
docker compose exec -T postgres psql -U lab -d petshop < postgres/checks.sql
```

Flink UI: http://localhost:8081

PostgreSQL: `localhost:5433`, `petshop`, `lab` / `lab`

## Повторная отправка

```bash
docker compose run --rm producer
```

## Ручной запуск джобы

```bash
docker compose exec jobmanager flink run -d -py /opt/lab/kafka_to_star.py
```