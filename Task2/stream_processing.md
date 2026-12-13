# Обработка событий в реальном времени

## Выбор движка

| | Apache Flink | Kafka Streams |
|---|---|---|
| Окна по времени события, watermarks, поздние события | Полноценно | Есть, но проще |
| Большое состояние (все ячейки города, все водители) | RocksDB, инкрементальные checkpoint в Object Storage | RocksDB внутри приложения, восстановление из changelog-топика медленное |
| Exactly-once в Kafka и внешние хранилища | Да (2PC sink) | Только Kafka -> Kafka |
| Эксплуатация | Отдельный кластер (Flink Kubernetes Operator) | Библиотека внутри сервиса |
| Опыт команды | Flink уже используется data-инженерами (из кейса) | Нет опыта, Java-библиотека, а сервисы на Python/Go |

Решение: тяжёлые и общие задачи (спрос, перераспределение, антифрод-фичи, загрузка в ClickHouse) делаем на Flink. Kafka Streams не используем: сервисы на Python и Go, а Java-библиотека ради простых агрегаций не окупается. Простые реакции на события остаются обычными консьюмерами внутри сервисов.

## Flink-задачи

| Задача | Вход | Логика | Выход |
|---|---|---|---|
| demand-supply | booking.trip.events, driver.status.events, geo.driver-location.events | По ячейкам H3 (resolution 8, ~0,7 км²) считает спрос (заказы и открытия приложения) и предложение (свободные водители). Скользящее окно 5 мин с шагом 15 с, watermark 10 с | pricing.surge.events, pricing.surge.state |
| surge-calculator | pricing.surge.events | Коэффициент = f(спрос / предложение) со сглаживанием, чтобы цена не прыгала каждые 15 с. Ограничение сверху по региону (регуляторные требования) | pricing.surge.state -> Redis кеш Pricing |
| driver-redistribution | pricing.surge.state, geo.driver-location.events | Ищет "горячие зоны", где свободных водителей больше нужного, и соседние ячейки с дефицитом. Формирует подсказки водителям и сигнал Dispatch "подождать подходящего водителя", а не отдавать заказ ближайшему из перегруженной зоны | pricing.redistribution.events |
| fraud-features | все события поездок, платежей, геопозиции | Онлайн-фичи для модели: число заказов с устройства за 10 мин, скорость между точками (телепортация GPS), совпадение маршрута пассажира и водителя. CEP-шаблоны (Flink CEP) | fraud.features (compact) -> Fraud Service |
| events-to-clickhouse | все топики | Пачки по 10 тыс. строк или 5 с в ClickHouse, exactly-once через идемпотентные вставки по event_id | ClickHouse (Task4) |
| location-freshness | geo.driver-location.events | Водитель "на линии", но нет точек 30 с -> помечаем недоступным для подбора | driver.availability.events |

Состояние задач сохраняется checkpoint'ами раз в 30 с в Object Storage. При падении задача продолжает с последнего checkpoint, события перечитываются из Kafka, дубликаты на выходе отсекаются (exactly-once sink или event_id).
