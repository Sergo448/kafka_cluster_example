# Event Analytics Platform

Система аналитики пользовательских событий на базе Java, Apache Kafka и ClickHouse.

Проект симулирует поток пользовательских событий (клики, просмотры, покупки), передаёт их через Kafka-кластер из 3 брокеров и записывает в ClickHouse для аналитики.

```
[Producer Service] --> [Kafka Cluster (3 брокера)] --> [Consumer Service] --> [ClickHouse]
  генерит события       + ZooKeeper                    читает + batch          хранит для
  (user events)         6 партиций, RF=3               insert                  аналитики
```

---

## Оглавление

1. [Требования](#требования)
2. [Структура проекта](#структура-проекта)
3. [Стек технологий](#стек-технологий)
4. [Архитектура](#архитектура)
5. [Быстрый старт](#быстрый-старт)
6. [Подробная инструкция по запуску](#подробная-инструкция-по-запуску)
7. [Проверка работы](#проверка-работы)
8. [Эксперименты](#эксперименты)
9. [Ключевые концепции](#ключевые-концепции)
10. [Частые проблемы и их решения](#частые-проблемы-и-их-решения)
11. [Полезные команды](#полезные-команды)

---

## Требования

Перед началом работы убедитесь, что у вас установлены:

| Инструмент | Минимальная версия | Для чего нужен |
|---|---|---|
| **Java (JDK)** | 17 | Компиляция и запуск Java-сервисов |
| **Maven** | 3.8+ | Сборка проекта |
| **Docker** | 20.10+ | Запуск Kafka, ZooKeeper, ClickHouse |
| **Docker Compose** | 2.0+ | Оркестрация контейнеров |

### Как проверить, что всё установлено

Откройте терминал и выполните:

```bash
java -version
# Ожидание: openjdk version "17.x.x" или выше

mvn -version
# Ожидание: Apache Maven 3.8.x или выше

docker --version
# Ожидание: Docker version 20.10.x или выше

docker compose version
# Ожидание: Docker Compose version v2.x.x
```

Если какой-то команды нет — установите соответствующий инструмент:
- **Java 17**: [Adoptium (Eclipse Temurin)](https://adoptium.net/)
- **Maven**: [Maven Downloads](https://maven.apache.org/download.cgi)
- **Docker Desktop**: [Docker Desktop](https://www.docker.com/products/docker-desktop/)

---

## Структура проекта

```
kafka_cluster_example/
├── docker-compose.yml                # Инфраструктура: Kafka, ZooKeeper, ClickHouse, Kafka UI
├── clickhouse/
│   └── init.sql                      # SQL-скрипт создания таблицы в ClickHouse
├── shared/                           # Общий модуль с DTO (Data Transfer Object)
│   ├── pom.xml
│   └── src/main/java/com/example/shared/dto/
│       └── UserEvent.java            # Модель события
├── producer-service/                 # Сервис-продюсер: генерирует и отправляет события в Kafka
│   ├── pom.xml
│   └── src/main/java/com/example/producer/
│       ├── ProducerApplication.java        # Точка входа
│       ├── config/KafkaTopicConfig.java    # Конфигурация топика Kafka
│       ├── service/EventProducerService.java  # Логика отправки событий
│       └── simulator/EventSimulator.java   # Генератор случайных событий
├── consumer-service/                 # Сервис-консьюмер: читает из Kafka и пишет в ClickHouse
│   ├── pom.xml
│   └── src/main/java/com/example/consumer/
│       ├── ConsumerApplication.java        # Точка входа
│       ├── config/ClickHouseConfig.java    # Подключение к ClickHouse
│       ├── config/KafkaConsumerConfig.java # Конфигурация Kafka consumer (batch mode)
│       ├── consumer/EventConsumer.java     # Kafka listener — принимает батчи событий
│       ├── processor/EventBatchProcessor.java  # Batch insert в ClickHouse
│       └── model/EnrichedEvent.java        # Событие + метаданные Kafka
└── README.md
```

### Что делает каждый модуль

- **shared** — содержит класс `UserEvent`, который используют оба сервиса. Это общая "модель данных".
- **producer-service** — Spring Boot приложение, которое каждые 10 мс генерирует случайное пользовательское событие и отправляет его в Kafka.
- **consumer-service** — Spring Boot приложение, которое читает события из Kafka батчами и вставляет их в ClickHouse.

---

## Стек технологий

| Технология | Версия | Роль в проекте |
|---|---|---|
| Java | 17 | Язык программирования |
| Spring Boot | 3.2.2 | Фреймворк для микросервисов |
| Apache Kafka | 7.5.0 (Confluent) | Брокер сообщений (3 брокера) |
| ZooKeeper | 7.5.0 (Confluent) | Координатор Kafka-кластера |
| ClickHouse | 24.1 | Колоночная СУБД для аналитики |
| Kafka UI | latest | Веб-интерфейс для мониторинга Kafka |
| Maven | 3.8+ | Система сборки |
| Docker Compose | 2.0+ | Оркестрация инфраструктуры |
| Lombok | - | Уменьшение boilerplate-кода в Java |

---

## Архитектура

### Как устроен поток данных

```
1. EventSimulator           2. Kafka Cluster              3. EventConsumer
   генерирует событие          хранит в партициях            читает батч
         |                          |                            |
         v                          v                            v
   EventProducerService       6 партиций, RF=3            EventBatchProcessor
   отправляет в Kafka         3 брокера                    вставляет в ClickHouse
   (ключ = userId)            MIN_INSYNC_REPLICAS=2        (batch insert)
```

### Подробнее о каждом шаге

**1. Генерация событий (Producer)**

`EventSimulator` каждые 10 мс создаёт случайное событие:
- Тип: `CLICK`, `VIEW`, `PURCHASE` или `ADD_TO_CART`
- Пользователь: случайный ID от 0 до 9999
- Страница: `/home`, `/catalog`, `/product/1`, `/cart` или `/checkout`
- Сумма: только для `PURCHASE` (от 10 до 1000)
- Свойства: браузер, ОС, страна

`EventProducerService` отправляет событие в Kafka, используя `userId` как ключ. Это гарантирует, что все события одного пользователя попадают в одну и ту же партицию, сохраняя порядок.

**2. Kafka Cluster**

Кластер из 3 брокеров:
- **6 партиций** — позволяют параллельно обрабатывать данные
- **Replication Factor = 3** — каждое сообщение хранится на всех 3 брокерах
- **Min In-Sync Replicas = 2** — запись считается успешной, когда минимум 2 реплики подтвердили получение
- **acks=all** — продюсер ждёт подтверждения от всех in-sync реплик
- **Idempotent producer** — защита от дублей при повторных отправках

**3. Запись в ClickHouse (Consumer)**

`EventConsumer` читает события батчами (до 500 за раз) с ручным подтверждением offset:
- Если вставка в ClickHouse прошла успешно — подтверждаем offset (`acknowledge()`)
- Если вставка упала — НЕ подтверждаем, Kafka перечитает батч
- Это называется **at-least-once** семантика: данные не теряются, но возможны дубли

---

## Быстрый старт

Для тех, кто хочет запустить всё быстро:

```bash
# 1. Перейдите в папку проекта
cd kafka_cluster_example

# 2. Поднимите инфраструктуру
docker compose up -d

# 3. Подождите 30 секунд, пока Kafka-кластер стартует

# 4. Соберите проект
mvn clean install

# 5. Запустите Producer (в первом терминале)
cd producer-service
mvn spring-boot:run

# 6. Запустите Consumer (во втором терминале)
cd consumer-service
mvn spring-boot:run

# 7. Проверьте данные в ClickHouse (в третьем терминале)
curl "http://localhost:8123/?query=SELECT+event_type,count()+FROM+analytics.user_events+GROUP+BY+event_type"
```

---

## Подробная инструкция по запуску

### Шаг 1. Запуск инфраструктуры

Откройте терминал в корневой папке проекта и выполните:

```bash
docker compose up -d
```

Эта команда скачает Docker-образы и запустит 6 контейнеров:

| Контейнер | Порт | Назначение |
|---|---|---|
| `zookeeper` | 2181 | Координатор Kafka-кластера |
| `kafka-1` | 9092 | Kafka брокер #1 |
| `kafka-2` | 9093 | Kafka брокер #2 |
| `kafka-3` | 9094 | Kafka брокер #3 |
| `kafka-ui` | 8080 | Веб-интерфейс Kafka |
| `clickhouse` | 8123, 9000 | Аналитическая БД |

Проверьте, что все контейнеры запустились:

```bash
docker compose ps
```

Все контейнеры должны быть в статусе `running`.

**Важно**: Подождите около 30 секунд после запуска. Kafka-брокерам нужно время, чтобы зарегистрироваться в ZooKeeper и сформировать кластер.

Вы можете проверить готовность кластера, открыв Kafka UI в браузере: [http://localhost:8080](http://localhost:8080). Должно отображаться 3 брокера.

### Шаг 2. Сборка проекта

В корневой папке проекта выполните:

```bash
mvn clean install
```

Эта команда:
1. Скомпилирует все 3 модуля (shared, producer-service, consumer-service)
2. Упакует их в JAR-файлы
3. Установит shared-модуль в локальный Maven-репозиторий (чтобы другие модули могли его использовать)

Если видите `BUILD SUCCESS` — всё хорошо.

### Шаг 3. Запуск Producer Service

Откройте **первый** терминал:

```bash
cd producer-service
mvn spring-boot:run
```

В логах вы увидите:
```
Started ProducerApplication in X.XX seconds
```

После этого каждые 10 мс будет генерироваться и отправляться событие в Kafka.

### Шаг 4. Запуск Consumer Service

Откройте **второй** терминал:

```bash
cd consumer-service
mvn spring-boot:run
```

В логах вы увидите сообщения вида:
```
Received batch: 500 events from partitions: [0, 1, 2]
Inserted 500 events in 45ms
```

Consumer читает события из Kafka батчами и вставляет их в ClickHouse.

### Шаг 5. Остановка

Для остановки сервисов нажмите `Ctrl+C` в каждом терминале.

Для остановки инфраструктуры:

```bash
docker compose down
```

Для полной очистки (удаление данных):

```bash
docker compose down -v
```

---

## Проверка работы

### Kafka UI

Откройте [http://localhost:8080](http://localhost:8080) в браузере.

Здесь вы можете:
- Увидеть 3 брокера в кластере
- Посмотреть топик `user-events` с 6 партициями
- Увидеть consumer group `analytics-consumer-group`
- Отслеживать consumer lag (отставание consumer от producer)
- Просматривать отдельные сообщения в топике

### Запрос данных из ClickHouse

Через `curl`:

```bash
# Количество событий по типам
curl "http://localhost:8123/?query=SELECT+event_type,+count()+as+cnt+FROM+analytics.user_events+GROUP+BY+event_type+ORDER+BY+cnt+DESC"

# Последние 10 событий
curl "http://localhost:8123/?query=SELECT+*+FROM+analytics.user_events+ORDER+BY+event_time+DESC+LIMIT+10"

# Общее количество событий
curl "http://localhost:8123/?query=SELECT+count()+FROM+analytics.user_events"

# Количество уникальных пользователей
curl "http://localhost:8123/?query=SELECT+uniq(user_id)+FROM+analytics.user_events"

# Сумма покупок
curl "http://localhost:8123/?query=SELECT+sum(amount)+FROM+analytics.user_events+WHERE+event_type='PURCHASE'"

# Распределение по партициям Kafka
curl "http://localhost:8123/?query=SELECT+kafka_partition,+count()+FROM+analytics.user_events+GROUP+BY+kafka_partition+ORDER+BY+kafka_partition"

# Топ-5 стран по количеству событий
curl "http://localhost:8123/?query=SELECT+properties['country']+as+country,+count()+as+cnt+FROM+analytics.user_events+GROUP+BY+country+ORDER+BY+cnt+DESC+LIMIT+5"
```

Через Docker (CLI-клиент ClickHouse):

```bash
docker exec -it clickhouse clickhouse-client

# В интерактивном клиенте:
SELECT event_type, count() FROM analytics.user_events GROUP BY event_type;
```

---

## Эксперименты

### 1. Стратегии ключей партиционирования

В файле `EventProducerService.java` измените ключ отправки:

```java
// Вариант 1 (по умолчанию): по userId — события одного пользователя в одной партиции
kafkaTemplate.send(topic, String.valueOf(event.getUserId()), event);

// Вариант 2: по типу события — все CLICK в одной партиции, все VIEW в другой и т.д.
kafkaTemplate.send(topic, event.getEventType(), event);

// Вариант 3: round-robin — равномерное распределение без ключа
kafkaTemplate.send(topic, event);
```

После изменения перезапустите Producer и посмотрите в ClickHouse, как изменилось распределение по партициям:

```bash
curl "http://localhost:8123/?query=SELECT+kafka_partition,+count()+FROM+analytics.user_events+GROUP+BY+kafka_partition+ORDER+BY+kafka_partition"
```

### 2. Rebalancing — запуск второго Consumer

Скомпилируйте consumer в JAR:

```bash
cd consumer-service
mvn package -DskipTests
```

Запустите второй инстанс consumer на другом порту:

```bash
java -jar target/consumer-service-1.0.0.jar --server.port=8083
```

В логах обоих consumer-ов вы увидите rebalancing — Kafka перераспределит партиции:
- Было: 1 consumer = 6 партиций
- Стало: 2 consumer-а = по 3 партиции каждому

### 3. Consumer Lag мониторинг

Остановите Consumer (Ctrl+C), но оставьте Producer работать. Затем проверьте lag:

```bash
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --group analytics-consumer-group --describe
```

Вы увидите таблицу с колонками:
- `CURRENT-OFFSET` — где сейчас consumer
- `LOG-END-OFFSET` — сколько всего сообщений
- `LAG` — разница (чем больше, тем сильнее consumer отстаёт)

Запустите Consumer обратно и наблюдайте, как lag уменьшается.

### 4. Симуляция падения брокера

```bash
# Останавливаем один из трёх брокеров
docker stop kafka-2

# Producer продолжает работать!
# Потому что 2 из 3 брокеров живы, а MIN_INSYNC_REPLICAS=2

# Восстанавливаем брокер
docker start kafka-2

# В Kafka UI наблюдайте, как брокер возвращается в кластер
# и реплики синхронизируются
```

**Что будет, если остановить 2 из 3 брокеров?**

```bash
docker stop kafka-2
docker stop kafka-3
# Producer начнёт получать ошибки!
# Остался 1 брокер, а нужно MIN_INSYNC_REPLICAS=2
```

---

## Ключевые концепции

Этот проект покрывает следующие важные концепции Kafka:

| Концепция | Где реализована | Зачем нужна |
|---|---|---|
| **Producer acks=all + idempotence** | `application.yml` producer-service | Гарантирует, что сообщение записано на все in-sync реплики, без дублей при retry |
| **Партиционирование по ключу** | `EventProducerService.sendEvent()` | Все события одного пользователя идут в одну партицию — сохраняется порядок |
| **Manual offset commit** | `EventConsumer.acknowledge()` | Offset подтверждается только после успешной вставки в ClickHouse |
| **Batch consume + batch insert** | `EventConsumer` + `EventBatchProcessor` | Эффективная обработка и запись данных большими порциями |
| **Consumer group rebalancing** | Запуск 2+ инстансов consumer | Kafka автоматически распределяет партиции между consumer-ами |
| **Replication factor + broker failure** | `docker stop kafka-2` | Данные не теряются при падении одного брокера |
| **Consumer lag monitoring** | Kafka UI + CLI | Отслеживание отставания consumer от producer |
| **At-least-once семантика** | Логика коммита оффсетов | Данные не теряются, возможны дубли (но это допустимо для аналитики) |
| **Kafka metadata в БД** | `EnrichedEvent` + ClickHouse schema | Сохраняем partition и offset для дебага и дедупликации |

---

## Частые проблемы и их решения

### "Connection refused" при запуске сервисов

**Причина**: Kafka ещё не полностью запустилась.

**Решение**: Подождите 30-60 секунд после `docker compose up -d`. Проверьте статус:
```bash
docker compose ps
docker compose logs kafka-1 | tail -20
```

### Producer не может отправить сообщение

**Причина**: Недостаточно in-sync реплик.

**Решение**: Проверьте, что все 3 брокера запущены:
```bash
docker compose ps | grep kafka
```

### Consumer не получает сообщения

**Причина 1**: Топик ещё не создан.

**Решение**: Producer автоматически создаёт топик при первом запуске. Убедитесь, что Producer был запущен хотя бы раз.

**Причина 2**: Consumer group уже прочитал все сообщения.

**Решение**: Проверьте lag:
```bash
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --group analytics-consumer-group --describe
```

### "Table analytics.user_events doesn't exist"

**Причина**: ClickHouse не выполнил init.sql при старте.

**Решение**: Выполните SQL вручную:
```bash
docker exec -it clickhouse clickhouse-client --query "$(cat clickhouse/init.sql)"
```

### Ошибка сборки Maven "Could not resolve dependencies"

**Причина**: Shared-модуль не установлен в локальный репозиторий.

**Решение**: Соберите проект из корневой папки:
```bash
mvn clean install
```

### Недостаточно памяти для Docker

**Причина**: Kafka-кластер из 3 брокеров + ZooKeeper + ClickHouse требует ~4 ГБ RAM.

**Решение**: В Docker Desktop увеличьте лимит памяти: Settings -> Resources -> Memory -> 6 ГБ минимум.

---

## Полезные команды

### Docker Compose

```bash
# Запуск инфраструктуры
docker compose up -d

# Статус контейнеров
docker compose ps

# Логи конкретного контейнера
docker compose logs -f kafka-1
docker compose logs -f clickhouse

# Остановка
docker compose down

# Остановка с удалением данных (volumes)
docker compose down -v
```

### Kafka CLI (из контейнера)

```bash
# Список топиков
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list

# Описание топика
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --topic user-events --describe

# Чтение сообщений из топика (последние 5)
docker exec kafka-1 kafka-console-consumer --bootstrap-server kafka-1:29092 --topic user-events --from-beginning --max-messages 5

# Информация о consumer groups
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --list

# Детали consumer group (lag)
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --group analytics-consumer-group --describe
```

### Maven

```bash
# Сборка всего проекта
mvn clean install

# Запуск конкретного сервиса
cd producer-service && mvn spring-boot:run
cd consumer-service && mvn spring-boot:run

# Сборка JAR без тестов
mvn package -DskipTests
```

### ClickHouse

```bash
# Интерактивный клиент
docker exec -it clickhouse clickhouse-client

# Запрос через HTTP API
curl "http://localhost:8123/?query=SELECT+count()+FROM+analytics.user_events"
```
