# Homework 05 — Apache Kafka

Моніторинг температури та вологості: незалежні датчики публікують показники,
обробник перевіряє пороги та надсилає сповіщення в окремі топіки.

## Середовище

- Docker Desktop із Linux containers, Docker Compose.
- Apache Kafka 4.0.2 у режимі KRaft, без ZooKeeper.
- Python 3.11+; перевірено на Python 3.14.
- kafka-python 3.0.13.

## Запуск

У корені репозиторію:

```powershell
docker compose up -d --wait
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe create_topics.py
```

Брокер доступний за адресою `127.0.0.1:9092`. Дані зберігаються в Docker volume.
Сервіс `kafka-init` налаштовує права на каталог даних і завершується.

Топіки мають по дві партиції та replication factor 1:

- `building_sensors_denys_kniaziev`
- `temperature_alerts_denys_kniaziev`
- `humidity_alerts_denys_kniaziev`

Повторний запуск `create_topics.py` залишає наявні топіки.
Адресу брокера та суфікс можна змінити через `KAFKA_BOOTSTRAP_SERVERS`
і `KAFKA_TOPIC_SUFFIX` перед запуском усіх скриптів.

В окремих терміналах запустити обробник, читач сповіщень і два датчики:

```powershell
# Термінал 1
.venv\Scripts\python.exe process_sensors.py

# Термінал 2
.venv\Scripts\python.exe consume_alerts.py

# Термінал 3
.venv\Scripts\python.exe sensor_producer.py --sensor-id 101

# Термінал 4
.venv\Scripts\python.exe sensor_producer.py --sensor-id 202
```

Кожний запуск `sensor_producer.py` представляє один датчик.
Без `--sensor-id` створюється випадковий ID, сталий для поточного запуску.
Параметр `--interval` задає інтервал у секундах, `--count` — кількість
показників (0 означає безперервний запуск), `--seed` — початкове значення генератора.
Ctrl+C зупиняє скрипт.

У Linux команди ті самі, але Python середовища розташований у `.venv/bin/python`.

## Формат і правила

Повідомлення датчика — JSON із полями `sensor_id`, `timestamp` (UTC),
`temperature` і `humidity`. Температура генерується в межах 25–45 °C,
вологість — 15–85%. Ключ Kafka-повідомлення — ID датчика.

- Температура **> 40 °C** → `temperature_alerts_denys_kniaziev`.
- Вологість **< 20% або > 80%** → `humidity_alerts_denys_kniaziev`.
- Значення рівно 40 °C, 20% та 80% сповіщення не створюють.
- Одне вимірювання може створити обидва сповіщення.

Сповіщення зберігає всі поля вимірювання та додає `alert_type` і `message`.
Обробник виводить отримані значення, рішення фільтра та підтверджені
`topic/partition/offset` для відправлених записів.
Читач підписаний на обидва топіки сповіщень.

Offsets фіксуються після підтвердження відправок брокером.
Після збою між відправкою та фіксацією offset повторна обробка може створити
дублікати сповіщень: схема має семантику at-least-once.
Повторний запуск читача з тим самим `group-id` продовжує читання зі збереженої позиції.
Щоб прочитати історію з початку, можна передати новий `--group-id`.

## Перевірки

```powershell
# Правила фільтрації та генерація показників
.venv\Scripts\python.exe -m unittest discover -s tests -v

# Додатково: наскрізний тест із запущеною Kafka
$env:RUN_KAFKA_INTEGRATION = "1"
.venv\Scripts\python.exe -m unittest discover -s tests -v
Remove-Item Env:RUN_KAFKA_INTEGRATION
```

Наскрізний тест запускає два датчики паралельно, перевіряє доставку 16 показників
і восьми контрольних записів, строгі межі порогів та маршрутизацію всіх сповіщень.
Він створює власні топіки з унікальним суфіксом і видаляє їх після завершення.
Результат: **24 показники, 11 очікуваних сповіщень; усі тести пройшли**.
Також перевірено збереження топіків після перезапуску брокера.

## Результат демонстрації

Два датчики з ID 101 і 202 працювали одночасно, по 10 показників кожний.
Для відтворення послідовностей використано `--seed 42` та `--seed 17`.

| Топік | Кількість повідомлень |
| --- | ---: |
| building_sensors_denys_kniaziev | 20 |
| temperature_alerts_denys_kniaziev | 5 |
| humidity_alerts_denys_kniaziev | 5 |

Читач отримав усі 10 сповіщень.

[Документ із п’ятьма скриншотами та описом](ДЗ5_Denys_Kniaziev.docx)

1. [Створені топіки](screenshots/p1_topics.png).
2. [Два одночасні датчики](screenshots/p2_sensors.png).
3. [Отримання та фільтрація показників](screenshots/p3_filtering.png).
4. [Підтвердження відправок у топіки сповіщень](screenshots/p4_delivery.png).
5. [Читання збережених сповіщень](screenshots/p5_alerts.png).

Зупинити брокер зі збереженням даних: `docker compose down`.

Довідка: [Kafka Docker](https://kafka.apache.org/40/getting-started/docker/),
[kafka-python](https://kafka-python.readthedocs.io/en/stable/).
