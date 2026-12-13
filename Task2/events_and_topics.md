# Доменные события и схема топиков Kafka

## Модель событий

Каждое событие - факт, который уже произошёл, в прошедшем времени. Владелец события - сервис, который владеет сущностью: только Booking публикует события поездки, только Payments события оплаты.

Общий конверт (Avro, хранится в Schema Registry):

| Поле | Назначение |
|---|---|
| event_id (UUID) | Идемпотентность у потребителей |
| event_type, schema_version | Тип и версия схемы |
| occurred_at | Время события у источника (для окон во Flink) |
| region_id | Регион, в котором произошло событие |
| tenant_id | Партнёр (см. Task5), по умолчанию gofuture |
| aggregate_id | trip_id, driver_id, payment_id: он же ключ партиции |
| trace_id | Сквозной трейсинг (заголовок traceparent) |
| payload | Данные события |

## Каталог событий

| Домен | Событие | Когда | Основные поля | Потребители |
|---|---|---|---|---|
| Booking | BookingCreated | Пассажир подтвердил заказ | trip_id, passenger_id, from, to, tariff, price_quote_id | Saga, Fraud, Analytics, Demand |
| Booking | BookingCancelled | Отмена пассажиром, водителем или системой | trip_id, cancelled_by, reason | Saga, Dispatch, Payments, Notification, Analytics |
| Booking | TripStarted | Водитель начал поездку | trip_id, driver_id, started_at | Notification, Analytics, Fraud |
| Booking | TripCompleted | Поездка завершена | trip_id, distance, duration, final_price | Saga, Payouts, Notification, Analytics, Fraud |
| Driver | DriverStatusChanged | Водитель вышел на линию, ушёл, стал занят | driver_id, status, vehicle_class | Dispatch, Demand, Analytics |
| Geography | DriverLocationUpdated | Каждые 4 с от водителя | driver_id, lat, lon, h3_cell, speed, heading | Location index, Demand, Dispatch, Fraud, Analytics |
| Geography | DriverOfferSent / DriverOfferDeclined | Предложение заказа водителю и отказ | trip_id, driver_id, eta | Dispatch, Analytics |
| Geography | DriverAssigned | Водитель принял заказ | trip_id, driver_id, eta | Saga, Notification, Analytics |
| Geography | DriverNotFound | Подбор не удался за таймаут | trip_id, attempts | Saga |
| Pricing | PriceQuoted | Пассажиру показана цена | quote_id, h3_cell, base_price, surge, valid_until | Analytics, Fraud |
| Pricing | SurgeUpdated | Пересчитан коэффициент спроса по ячейке | h3_cell, surge, demand, supply | Pricing cache, Dispatch, Analytics |
| Pricing | RedistributionHintIssued | Рекомендация водителям сменить зону | h3_cell_from, h3_cell_to, bonus | Notification, Driver app |
| Payments | PaymentAuthorized / PaymentAuthorizationFailed | Холд на карте | payment_id, trip_id, amount | Saga |
| Payments | PaymentCaptured / PaymentCaptureFailed | Списание после поездки | payment_id, amount | Saga, Payouts, Analytics |
| Payments | PaymentRefunded | Возврат | payment_id, amount, reason | Notification, Analytics |
| Payments | PayoutCompleted / PayoutFailed | Выплата водителю банком | payout_id, driver_id, amount | Notification, Analytics |
| Fraud | FraudCheckCompleted | Скоринг заказа или платежа | subject_id, score, decision (allow/review/deny) | Saga, Analytics |
| Notification | NotificationDelivered / NotificationFailed | Результат отправки push | notification_id, channel | Analytics |

Отдельно от событий есть команды Saga (повелительное наклонение, адресованы одному сервису): AuthorizePayment, CapturePayment, ReleasePayment, FindDriver, ReleaseDriver, CheckFraud. Они живут в отдельных топиках *.commands, подробнее в [saga.md](saga.md).

## Партиционирование по регионам

Регион выносится на уровень кластера, а внутри региона ключ партиции выбирается по сущности.

1. Отдельный кластер Kafka в каждом регионе (Москва, Сингапур, Сан-Паулу и т.д., см. Task3). Поездка, водитель и платёж живут в одном регионе, поэтому межрегиональный трафик в горячем пути не нужен, а авария в одном регионе не затрагивает другие. Это и есть партиционирование по регионам на верхнем уровне.
2. Внутри региона ключ партиции обеспечивает порядок событий одной сущности: все события поездки идут по trip_id в одну партицию, все точки водителя по driver_id.
3. Глобальные топики для аналитики и ML: MirrorMaker 2 копирует нужные топики из всех регионов в центральный аналитический кластер с префиксом региона (sgp.booking.trip.events). Персональные данные при этом псевдонимизируются (Task3, комплаенс).

Почему не один глобальный кластер с ключом region_id: один кластер становится единой точкой отказа для всех стран, а межконтинентальная задержка (Сингапур - Москва ~200 мс) попадает в горячий путь. Ключ region_id ещё и создаёт горячие партиции: крупный город забивает одну партицию.

## Топики (в каждом региональном кластере)

Именование: `<домен>.<сущность>.<тип>`, версия схемы в Schema Registry, а не в имени.

| Топик | Ключ | Партиций | Retention | Cleanup | Примечание |
|---|---|---|---|---|---|
| booking.trip.events | trip_id | 48 | 7 дней | delete | Порядок событий поездки |
| booking.saga.commands / booking.saga.replies | trip_id | 48 | 3 дня | delete | Команды и ответы оркестратора |
| geo.driver-location.events | driver_id | 192 | 24 часа | delete | 175 тыс. событий/с на все регионы, самый большой поток. acks=1, потеря отдельной точки допустима |
| geo.dispatch.events | trip_id | 48 | 3 дня | delete | Офферы и назначения |
| driver.status.events | driver_id | 24 | 7 дней | delete | |
| driver.profile.state | driver_id | 12 | бессрочно | compact | Последнее состояние профиля для локальных копий в других сервисах |
| pricing.surge.events | h3_cell (res 8) | 24 | 24 часа | delete | Пишет Flink |
| pricing.surge.state | h3_cell | 24 | бессрочно | compact | Текущий коэффициент по ячейке |
| payments.payment.events | payment_id | 24 | 30 дней | delete | acks=all, idempotent producer |
| payments.payout.events | driver_id | 12 | 30 дней | delete | |
| fraud.decision.events | subject_id | 12 | 7 дней | delete | |
| notification.requests | user_id | 24 | 3 дня | delete | |
| <topic>.retry.1m, <topic>.retry.10m, <topic>.dlq | как у исходного | как у исходного | 14 дней | delete | Повторы и мёртвые письма, см. [reliability.md](reliability.md) |
| legacy.cdc.* | первичный ключ | 12 | 7 дней | delete | CDC из монолита на время миграции (Task1) |

Количество партиций для геопозиции: на регион до ~70 тыс. событий/с, один консьюмер Flink-задачи обрабатывает ~5 тыс. событий/с с обогащением, получаем ~15 параллельных потребителей. 192 партиции оставляют запас на рост x10 без перешардирования, а менять число партиций у топика с ключом больно (ломается порядок).

Все топики: replication.factor=3 по трём зонам доступности, min.insync.replicas=2 (кроме геопозиции).
