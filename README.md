# High Load Systems · онлайн-покер

Тема №29. No-Limit Texas Hold’em на игровых фишках, до 6 игроков за столом и 4 PvP-столов на аккаунт. Фишки можно купить, получить за рекламу или перевести другому игроку. Вывода денег нет. В учебном режиме за отдельным столом играют Rust-боты, а собственная LLM объясняет решения.

| Этап | Результат | Задание | Сдача |
| --- | --- | --- | --- |
| ДЗ 1 | [Требования, сценарии и нагрузка](docs/1-requirements.md) | [PDF](DZ1.pdf) · [Условия](docs/homework/hw-1.md) | [PR №2](https://github.com/TheAngryAndry/high-load-systems/pull/2) |
| ДЗ 2 | [Архитектура, контракты, SLO](docs/2-architecture.md) | [PDF](DZ2.pdf) · [Критерии](docs/homework/hw-2.md) | [PR №3](https://github.com/TheAngryAndry/high-load-systems/pull/3) |
| ДЗ 3 | [Платформа и расчёты](docs/3-platform.md) · [Схема prod](docs/diagrams/deployment.svg) | [PDF](DZ3.pdf) · [Критерии](docs/homework/hw-3.md) | Проверено локально 14 декабря 2026 года |
| ДЗ 4 | [Трафик, доставка и наблюдаемость](docs/4-operations.md) | [PDF](DZ4.pdf) · [Критерии](docs/homework/hw-4.md) | Проверено локально 20 декабря 2026 года |

Приложение ещё не реализовано. Ресурсы и производительность рассчитаны по модели нагрузки. Облако, платежи и GPU не подключались.

## ДЗ 4. Проверка эксплуатации

[Маршруты Istio](deploy/poker/templates/) · [Argo CD](deploy/argocd/) · [Метрики и алерты S3a](monitoring/). Скрипт проверяет dev и prod, включая изменённую платформу ДЗ 3. Нужны [инструменты из отчёта](docs/4-operations.md#5-локальная-проверка) и доступ к публичным архивам и реестрам. Кластер не нужен.

```bash
bash scripts/check_hw4.sh
```

## ДЗ 3. Проверка платформы

[Helm](deploy/poker/) описывает шесть процессов для dev и prod. [Terraform](infra/terraform/) задаёт облачные ресурсы, [платформа](infra/platform/) — Istio и Prometheus. Для запуска из корня нужны [инструменты из отчёта](docs/3-platform.md#8-локальная-проверка) и доступ к публичным схемам и чартам. Кластер и облачные ключи не нужны.

```bash
bash scripts/check_hw3.sh
```

## ДЗ 1 и 2. Проверка документов и контрактов

Для проверки ссылок, формул, OpenAPI и JSON Schema нужны Python 3.13 и [зависимости](scripts/requirements-hw2.txt). Для protobuf и SQL использовались protoc 34.1 и PostgreSQL 17.11. SQL-скрипт создаёт временную БД в /tmp. AsyncAPI проверяется по структуре и ссылкам.

```bash
python3 scripts/check_hw2.py
protoc --proto_path=api --descriptor_set_out=/tmp/hw2-contracts.pb api/game.proto api/coach.proto
bash scripts/check_hw2_sql.sh
```

После изменения [модели нагрузки](docs/load-model.json) команда `python3 scripts/check_hw2.py --write` обновляет CONTRACTS, LOAD, TRAFFIC, суммы связей и реестр timeout. TRACE, BUDGET, SLO и расчёты ДЗ 3 нужно сверить вручную.

[API](api/) · [Хранилища](db/) · [План курса](docs/course-plan.md) · [Архитектура](docs/architecture.md) · [Обучение](docs/training-assistant.md) · [Решения ADR](docs/adr/)
