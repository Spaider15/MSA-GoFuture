# Карта сервисов и доменные границы

Границы проводим по бизнес-возможностям (bounded context) и сразу привязываем к существующим продуктовым командам. По закону Конвея сервис, у которого нет одной команды-владельца, быстро превращается в новый монолит, поэтому у каждого сервиса ровно одна команда.

## Сервисы

| Команда | Сервис | За что отвечает | Владеет данными | Хранилище |
|---|---|---|---|---|
| Booking | Booking Service | Жизненный цикл поездки: заказ, отмена, статусы, история поездок пассажира | trips, trip_status_history, booking_requests | PostgreSQL, шардирование по region_id |
| Booking | Corporate Accounts Service | Корпоративные клиенты, сотрудники, лимиты, центры затрат | companies, employees, limits | PostgreSQL |
| Driver | Driver Service | Профиль водителя, документы, автомобили, смены, статус "на линии" | drivers, vehicles, shifts, documents | PostgreSQL, документы в Object Storage |
| Geography | Location Service | Приём геопозиции, текущее положение водителей, геоиндекс | driver_locations (только текущее состояние) | Redis (GEO) + Kafka, история в ClickHouse |
| Geography | Dispatch Service | Подбор водителя под заказ с учётом "умного" перераспределения, а не только ближайшего | dispatch_offers, assignments | Redis + PostgreSQL |
| Geography | Geo Service | Зоны, тарифные полигоны, расчёт ETA и маршрутов (адаптер к Яндекс Картам), геопоиск адресов | zones, polygons, address cache | PostgreSQL + PostGIS, Elasticsearch |
| Pricing | Pricing Service | Расчёт цены, тарифы, промокоды, коэффициент спроса (surge) | tariffs, price_quotes, promo | PostgreSQL, кеш в Redis |
| Pricing | Demand Service | Онлайн-расчёт спроса и предложения по геоячейкам для surge | supply_demand по ячейкам | Flink state + Redis |
| Payments | Payments Service | Оплата поездки, холд и списание через Яндекс Пэй, возвраты | payments, refunds, payment_methods (токены) | PostgreSQL, строгая согласованность |
| Payments | Payouts Service | Баланс водителя, выплаты через банковские API, комиссии | driver_balances, payouts, ledger | PostgreSQL (append-only ledger) |
| Notification | Notification Service | Push (FCM, APNS, HMS), SMS, email, шаблоны, настройки подписок | templates, delivery_log | PostgreSQL, лог доставки в ClickHouse |
| Fraud | Fraud Service | Скоринг заказов, водителей и платежей в реальном времени, блокировки | fraud_rules, scores, blocks | PostgreSQL + feature store |
| Analytics | Analytics Platform | Потоковая и пакетная аналитика, витрины, ML-фичи (подробно в Task4) | только копии данных из событий | Kafka -> ClickHouse, Object Storage |
| Платформа | API Gateway + BFF | Единая точка входа, маршрутизация между монолитом и сервисами, аутентификация, rate limiting | нет | нет |
| Платформа | Identity Service | Учётные записи пассажиров, водителей и сотрудников, OAuth2/OIDC, токены | users, credentials, sessions | Keycloak + PostgreSQL |

## Правила границ

1. Своя БД у каждого сервиса. Никаких общих таблиц и прямых SQL-запросов в чужую базу. Данные другого домена получаем через API или храним локальную копию, которую обновляем по событиям.
2. Синхронно только там, где ответ нужен сразу. Пример: Booking спрашивает у Pricing цену, пока пассажир ждёт. Всё остальное через события в Kafka: смена статуса поездки, оплата, уведомления.
3. Идентификаторы, а не объекты. Booking хранит driver_id, а не копию профиля водителя. Если нужно показать имя водителя, BFF собирает ответ из двух сервисов.
4. Location и Dispatch разделены. Location принимает 175 тыс. событий/с и должен быть максимально простым. Dispatch содержит сложную логику подбора и часто меняется. Если их объединить, каждый релиз логики подбора рискует потоком геопозиции.
5. Деньги отдельно от поездки. Payments и Payouts не знают о логике поездки, они получают команду "захолдировать" или "списать" с суммой и ключом идемпотентности.

## Что остаётся в монолите до конца миграции

Админка на Django Admin и редкие внутренние отчёты. Они переходят на API новых сервисов в последнюю очередь, потому что не влияют на нагрузку и доступность. Когда в монолите не остаётся бизнес-логики, он выключается (этап 7, см. [decomposition_order.md](decomposition_order.md)).
