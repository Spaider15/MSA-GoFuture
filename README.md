# MSA-GoFuture

Итоговый проект курса "Микросервисная архитектура": переход платформы агрегатора такси GoFuture с монолита на микросервисы.

Кейс. GoFuture работает на монолите Django с одной PostgreSQL. На пике в 100 тыс. поездок случаются каскадные отказы, MTTR больше 4 часов, новая функция выходит за полгода. Цели на год: 500 тыс. конкурентных поездок, 99,95-99,99% доступности, 3+ региона в ЮВА и Латинской Америке, динамическое ценообразование, партнёрская экосистема.

Все задания оформлены как ADR: контекст, требования, решение, альтернативы, компромиссы. Диаграммы в PlantUML (C4-PlantUML), рядом лежат отрисованные PNG.

| Задание | Что сделано | Ключевые артефакты |
|---|---|---|
| [Task1](Task1/README.md). Проектируем домены | НФТ с оценкой нагрузки, карта из 15 сервисов по 8 командам, план на год из 7 этапов (Strangler Fig), механизмы обратной совместимости, план миграции данных по каждому сервису | [НФТ](Task1/nfr.md), [карта сервисов](Task1/service_map.md), [очерёдность](Task1/decomposition_order.md), [C2 To-Be](Task1/c2_to_be.png), [совместимость](Task1/backward_compatibility.md), [миграция](Task1/data_migration.md) |
| [Task2](Task2/README.md). Event-Driven архитектура | 20+ доменных событий, региональные кластеры Kafka и схема топиков, Flink для surge и перераспределения водителей, гибридная Saga заказа, outbox/inbox/DLQ, метрики и инструменты мониторинга | [события и топики](Task2/events_and_topics.md), [Saga](Task2/saga.md), [Flink](Task2/stream_processing.md), [надёжность](Task2/reliability.md), [мониторинг](Task2/monitoring.md), [C2](Task2/c2_event_platform.png) |
| [Task3](Task3/README.md). Высокая нагрузка | 6 регионов на 3 континентах, схема репликации с домашним регионом данных, двухуровневая геомаршрутизация, failover-диаграмма и 13 сценариев отказа, средства защиты на C2 (красным), стратегия комплаенса | [регионы](Task3/regions.md), [репликация](Task3/replication.png), [геомаршрутизация](Task3/georouting.png), [failover](Task3/failover.md), [C2 с защитой](Task3/c2_security.png), [комплаенс](Task3/compliance.md) |
| [Task4](Task4/README.md). Платформа данных | Пайплайн Kafka/CDC -> Flink -> ClickHouse и lakehouse (Iceberg) -> Feast, MLflow, KServe и DataLens. Механизмы качества данных | [C4 пайплайна](Task4/c4_data_pipeline.png), [платформа](Task4/data_platform.md), [качество данных](Task4/data_quality.md) |
| [Task5](Task5/README.md). Мультитенантность | Изоляция Pool/Bridge/Silo, Keycloak с организациями и SSO, автоматический онбординг через Saga, мониторинг по тенантам, таблица ролей | [C2](Task5/c2_multitenant.png), [C3](Task5/c3_tenant_management.png), [роли](Task5/roles.md), [онбординг](Task5/onboarding.md) |

## Как пересобрать диаграммы

```
java -jar plantuml.jar -tpng Task*/*.puml
```

Нужны Java и Graphviz. C4-PlantUML подключается из стандартной библиотеки PlantUML (`!include <C4/C4_Container>`).
