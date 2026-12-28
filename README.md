# C07. Готелі: бронювання номерів

Один проєкт для двох курсів: сайт бронювання для гостей і платформа, яка приймає бронювання партнерських каналів, розподіляє номери й рахує аналітику.

[Проєкт](#2-проєкт) · [Архітектура](#3-архітектура) · [Запуск](#5-збирання-й-запуск) · [Web](#61-обмін-даними-у-webзастосунках) · [DPC](#62-розподілені-та-паралельні-обчислення) · [Досліди](#7-досліди) · [Межі гарантій](#8-межі-гарантій-і-керовані-відмови)

## 1. Курс і тема

| | |
|---|---|
| Курси | «Обмін даними у Web‑застосунках» (далі Web), «Розподілені та паралельні обчислення» (далі DPC) |
| Тема | C07. Готелі, спільний проєкт двох курсів |
| Виконавець | Горохов Артем |
| Обсяг | 6 лабораторних із кожного курсу, усі основні пункти «О» |

## 2. Проєкт

Гість бронює номер певного типу на кілька ночей і вносить передоплату за першу ніч. Партнерський канал надсилає такі самі бронювання через чергу. Номери в обох каналів спільні.

**Ролі.** Гість (`user`) бачить і змінює лише свої бронювання. Адміністратор готелю (`staff`) закриває тип номера на ремонт. Партнерський канал працює за токеном платформи.

**Головна операція.** Забронювати тип номера на N ночей: `POST /v1/bookings` на сайті, `POST /v1/channel-bookings` для каналу.

### Модель області

| Сутність | Зміст |
|---|---|
| `hotel`, `room_type`, `room` | готель із часовим поясом і валютою, тип номера, конкретний номер |
| `room_night` | **спільний ресурс**: залишок і ціна типу номера на одну ніч |
| `booking` | бронювання обох каналів (`source`: `web` або `channel`) |
| `operation` | передоплата: `pending → running → succeeded \| failed` |
| `channel_request` | запит каналу: `queued → processing → done \| rejected \| failed` |
| `room_assignment` | номер, який призначив розподільник |

```mermaid
stateDiagram-v2
    [*] --> held: гість забронював
    [*] --> confirmed: канал забронював
    held --> confirmed: передоплату прийнято
    held --> expired: минуло 15 хв
    held --> cancelled: гість скасував
    confirmed --> cancelled: гість скасував
```

**Інваріанти**

1. На кожну ніч бронювань типу не більше, ніж номерів цього типу.
2. Бронювання займає всі свої ночі або жодної.
3. Один `Idempotency-Key`, `request_id` чи операція передоплати дають не більше одного ефекту.
4. В одному номері на одну ніч один гість.

**Числові параметри** (навчальні припущення)

| Параметр | Значення |
|---|---|
| Тривалість | 1–30 ночей, проміжок `[заїзд, виїзд)` |
| Вартість | сума цін ночей; передоплата дорівнює ціні першої ночі |
| Гроші | цілі копійки (гроші) у валюті готелю |
| Час | дата заїзду – `date` у поясі готелю, моменти – `timestamptz` |
| Утримання без оплати | 15 хв |
| Ночі у продажу | 01.10.2026 – 31.12.2028, у вихідні ціна на 20 % вища |

**Обчислення платформи.** Розрахунок ЛР2 – номероночі мережі за рік: інтеграл зайнятості `n(d) = N(0,6 + 0,3·cos(2π(d−196)/365))`, N = 1000. Пакетний звіт – завантаженість і середня ціна за готелями й місяцями. Потік – кількість заїздів за годину в кожному готелі.

## 3. Архітектура

```mermaid
flowchart LR
    client["Клієнт гостя<br/>:8081"] --> nginx["nginx<br/>:8080"]
    subgraph web["Web"]
        nginx --> app["app-a, app-b"]
        nginx --> gw["gateway-a, gateway-b<br/>WebSocket"]
        pub["publisher"]
        worker["worker"]
    end
    subgraph shared["Спільне"]
        pg[("PostgreSQL")]
        kafka[["Kafka"]]
    end
    subgraph dpc["DPC"]
        api["api :8000<br/>черга та обробники"]
        ray["Ray"]
        coord["coordinator-a, -b"]
        etcd[("etcd")]
        spark["Spark<br/>звіт і потік"]
    end
    app --> pg
    gw --> pg
    pg --> pub --> kafka
    kafka --> worker --> pg
    worker --> sim["Симулятор<br/>оплати"]
    kafka --> gw
    partner["Партнерський канал"] --> api
    api --> pg
    api --> ray -- ефект --> api
    coord -- оренда ролі --> etcd
    coord -- номер і покоління --> api
    api -- запуск звіту --> spark
    kafka -- stay-events --> spark --> pg
```

### Шари коду

Весь серверний код – один пакет `backend/hotels`; роль процесу задає команда `python -m hotels <process>`.

```mermaid
flowchart LR
    processes --> presentation --> application --> domain
    processes --> application
    application --> infrastructure --> domain
```

- `domain` – правила без вводу‑виводу; поточний час завжди параметр.
- `application` – сценарії та межі транзакцій: `web` – сайт, `dpc` – платформа, `shared` – спільне для обох (продаж, ночі, ідемпотентність). `web` і `dpc` не імпортують один одного.
- `infrastructure` – SQL, Kafka, etcd, Ray, платіжний шлюз.
- `presentation` – HTTP і WebSocket: схеми, коди відповідей.

Напрям залежностей і поділ на `web` та `dpc` перевіряє [test_layers.py](backend/tests/test_layers.py).

### Шлях бронювання й сповіщення

```mermaid
sequenceDiagram
    actor G as Гість
    participant A as app-a / app-b
    participant P as PostgreSQL
    participant K as Kafka
    participant W as worker
    participant S as Оплата
    participant V as Шлюзи

    G->>A: POST /v1/bookings
    A->>P: ночі − 1, бронювання, ключ, подія (одна транзакція)
    A-->>G: 201 held
    G->>A: POST …/prepayments
    A->>P: операція та подія
    A-->>G: 202 + Location
    P->>K: publisher
    K->>W: prepayment.requested
    W->>S: POST /charge, ключ = id операції
    W->>P: confirmed, результат, сповіщення (одна транзакція)
    P->>K: publisher
    K->>V: notifications
    V-->>G: booking.confirmed
```

Запит каналу йде через обмежену чергу `api` → задачу Ray з повільним викликом → `POST …/effect`, який застосовує те саме правило бронювання.

### Спільний проєкт

| Питання | Відповідь |
|---|---|
| Спільні ідентифікатори | `room_type_id`, ніч (`date`), `booking_id` |
| Хто займає ночі | сайт – для гостей, `api` – для каналів; обидва через [sale.create](backend/hotels/application/shared/sale.py) під блокуванням рядків `room_night` |
| Хто веде передоплату, скасування, строк | лише Web |
| Хто призначає номер | лише розподільник DPC через `api` |
| Події | `domain-events`: `booking.created`, `booking.cancelled`, `prepayment.requested`, `prepayment.succeeded`, `room.ready`; `notifications` – сповіщення гостям |
| Повтори | подію впізнають за `event_id` (`processed_message`), запит каналу – за `request_id`, оплату – за id операції |
| Запізнілі повідомлення | обробник перевіряє поточний стан рядка, а не порядок надходження |
| DPC не працює | сайт бронює й приймає оплату; номери буде призначено після відновлення |
| Web не працює | канали бронюють далі; події чекають у таблиці `outbox` |

**Наскрізний приклад.** Гість бронює й оплачує номер (Web) → бронювання стає `confirmed` → розподільник призначає номер і записує `room.ready` (DPC) → `worker` створює сповіщення «номер готовий» → гість бачить його в клієнті.

## 4. Структура репозиторію

| Шлях | Відповідальність |
|---|---|
| [backend/hotels](backend/hotels) | серверний код обох курсів, шари описано вище |
| [backend/tests](backend/tests) | домен, межі шарів, стійкість до відмов, SQL на справжній PostgreSQL, відповідність маршрутів контрактам |
| [contracts](contracts) | OpenAPI 3.1 для Web і DPC; `compat/` – збережені запити й подія версії 1 |
| [migrations](migrations) | версійні SQL‑міграції та демонстраційні дані |
| [client](client) | клієнт гостя: HTML і модулі JavaScript без збирання |
| [analytics](analytics) | образ Spark, пакетний звіт, потокова задача |
| [deploy](deploy) | файли Compose (`infra`, `web`, `dpc`, `tests`), nginx, Kafka, міграції, Spark |
| [tools](tools) | генератори даних, симулятор оплати, сторінка чужого сайту |
| [experiments](experiments) | досліди, [опис і таблиці](experiments/README.md), виміряні дані (`results/*.json`) |
| [checks.yaml](checks.yaml) | налаштування засобу `check` викладача |

## 5. Збирання й запуск

**Вимоги:** Docker 29 з Compose 5, 8 ГБ пам'яті для Docker, 4 ядра. Клієнт, генератори й досліди потребують Python 3.15 без додаткових пакетів. Порти з [таблиці нижче](#порти-й-адреси) мають бути вільні.

Зібрати образи, застосувати міграції й запустити всі сервіси:

```powershell
docker compose up -d --build --wait
```

Запустити клієнт і відкрити <http://localhost:8081>:

```powershell
python -m http.server 8081 --bind 127.0.0.1 --directory client
```

| Логін | Пароль | Роль |
|---|---|---|
| `guest1`, `guest2` | `guest-pass` | гість |
| `admin` | `admin-pass` | адміністратор |

Токен API платформи: `dev-token`.

### Порти й адреси

Порти доступні лише з комп'ютера, де запущено систему.

| Порт | Що це | Для чого, що перевірити |
|---|---|---|
| [8081](http://localhost:8081) | **сайт гостя** | вхід, бронювання, передоплата, сповіщення; команда запуску вище |
| [8080](http://localhost:8080/health) | nginx, єдиний вхід до Web API | розподіляє запити сайту між `app-a` і `app-b`, а WebSocket – між шлюзами; [готовність](http://localhost:8080/ready), [метрики](http://localhost:8080/metrics) |
| [8001](http://localhost:8001/health) | `app-a`, перший екземпляр Web API | звернутися до нього напряму, без nginx |
| [8002](http://localhost:8002/health) | `app-b`, другий екземпляр Web API | те саме; разом показують, що екземпляри рівноправні |
| [8091](http://localhost:8091/health) | `gateway-a`, перший шлюз сповіщень | тримає WebSocket‑з'єднання гостей |
| [8092](http://localhost:8092/health) | `gateway-b`, другий шлюз сповіщень | приймає гостей, якщо перший зупинено |
| [8090](http://localhost:8090/effects) | симулятор оплати, замість справжнього банку | списання за кожним ключем: видно, що повторних немає |
| [8082](http://localhost:8082) | сторінка чужого сайту | перевірка захисту в ЛР3 Web; запуск: `python -m http.server 8082 --bind 127.0.0.1 --directory tools/evil-origin` |
| [8000](http://localhost:8000/health) | API платформи DPC | приймає бронювання каналів, розрахунки, звіти; [готовність](http://localhost:8000/ready), [метрики черги](http://localhost:8000/metrics), [для Prometheus](http://localhost:8000/metrics/prom) |
| [8265](http://localhost:8265) | панель Ray | вузли кластера й задачі (ЛР3 DPC) |
| [8280](http://localhost:8280) | панель кластера Spark | два виконавці та запущені програми (ЛР4 DPC) |
| [4040](http://localhost:4040) | сторінка звіту Spark | етапи, задачі й план; відкривається, лише поки звіт рахується (ЛР4 DPC) |
| [4041](http://localhost:4041) | сторінка потоку Spark | оброблення подій заїзду пакетами (ЛР5 DPC) |
| [18080](http://localhost:18080) | історія Spark | завершені звіти; запуск: `docker compose --profile history up -d spark-history` |
| [2379](http://localhost:2379/health) | etcd | зберігає оренду ролі координатора (ЛР6 DPC) |
| 5432 | PostgreSQL, спільна база даних | без вебсторінки; база, користувач і пароль – `app` |
| 9094 | Kafka, черга подій | без вебсторінки; підключення з комп'ютера, а сервіси між собою використовують `kafka:9092` |

Маршрути `/v1/…` потребують входу або токена, тому за прямим посиланням у браузері відповідають 401.

<details>
<summary><b>Дані для Spark і потоку</b> (потрібні для ЛР4–5 DPC)</summary>

```powershell
docker compose exec api python /generator/generate_history.py /generator/specs/report-small.json --extend /generator/specs/hotel_columns.py --out /data/datasets/small --jobs 4
```

```powershell
docker compose exec api python /generator/generate_history.py /generator/specs/report-large.json --extend /generator/specs/hotel_columns.py --out /data/datasets/large --jobs 4
```

```powershell
docker compose exec api sh -c 'mkdir -p /data/events; for s in clean normal very-late; do python /generator/generate_events.py /generator/specs/stay-events.json --scenario $s --out /data/events/$s.jsonl; done'
```

```powershell
docker compose exec api python -m hotels replay_events /data/events/normal.jsonl
```

</details>

**Міграції** застосовує сервіс `migrate` під час запуску, до версії 010. Пакети послуг вмикає `docker compose exec app-a python -m hotels service_packages on`. Міграції 011–012 запускають окремо, бо після них немає повернення на попередню версію ([межа повернення](#зміна-системи-версії-n-і-n1)).

**Параметри** з типовими значеннями перелічено в [.env.example](.env.example). Найважливіші:

| Параметр | Типово | Значення |
|---|---|---|
| `QUEUE_CAPACITY` | 50 | місткість черги `api` |
| `EXECUTION` | `ray` | де виконується повільний виклик: `local` – пул ЛР1, `ray` – задачі ЛР3 |
| `WORKERS` | 4 | обробники в режимі `local` |
| `IN_FLIGHT_LIMIT` | 8 | незавершені задачі в режимі `ray` |
| `RESOURCE_PROTECTION`, `FENCING` | `on` | захист інваріантів; `off` діє лише в готелі `sandbox` |
| `WATERMARK_MINUTES` | 20 | допустиме запізнення подій |
| `LEASE_TTL_S` | 5 | строк оренди ролі |

**Перевірка всього однією командою** (тести, контракти, 24 досліди):

```powershell
python experiments/run.py
```

`--list` показує перелік, а назва запускає окремий дослід: `python experiments/run.py web2-race`.

**Швидкі перевірки** без запущеної системи. Ті самі команди виконує [GitHub Actions](.github/workflows/checks.yml) для кожного pull request і push у `main`:

```powershell
docker compose run --rm --build tests
```

```powershell
docker compose run --rm contracts
```

Перша запускає ruff і pytest. Блокування, обмеження та ідемпотентність [test_database.py](backend/tests/test_database.py) перевіряє на справжній PostgreSQL: окремий контейнер `test-db` тримає дані лише в пам'яті, і кожен тест отримує свою копію бази.

## 6. Лабораторні роботи

Шляхи нижче – від `backend/hotels`, якщо не вказано інше. Назва в останньому стовпці – [дослід](experiments/README.md).

### 6.1. Обмін даними у Web‑застосунках

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| **ЛР1. Модель, API, клієнт** | | |
| О1.1 Модель області | [розділ 2](#модель-області), `domain/` | `backend/tests/test_domain.py` |
| О1.2 Схема БД | [migrations](migrations) | обмеження `CHECK`, `UNIQUE`, `EXCLUDE` у БД |
| О1.3 Контракт | [web.openapi.yaml](contracts/web.openapi.yaml), `presentation/common/problems.py` | redocly lint, `test_contracts.py` |
| О1.4 Головна операція | `application/web/bookings.py`, `application/shared/sale.py`, `application/shared/reservation.py` | `web1-contract` |
| О1.5 Список із курсором | `presentation/web/cursor.py`, `repositories/bookings.py` | `web1-contract` |
| О1.6 `/health`, журнал | `presentation/common/http.py`, `infrastructure/jsonlog.py` | `web1-contract` |
| О1.7 Клієнт | [client](client) | вручну в браузері |
| **ЛР2. Одночасність і повтори** | | |
| О2.1 Інваріант | `application/shared/reservation.py`: `SELECT … FOR UPDATE` усіх ночей за зростанням дати | `web2-race` |
| О2.2 Ідемпотентність | `application/shared/idempotency.py` | `web2-idempotency` |
| О2.3 Втрачена відповідь | `presentation/web/bookings.py`, `infrastructure/faults.py` | `web2-lost-response` |
| О2.4 Повтори в клієнті | [retry.js](client/js/retry.js) | вручну: зупинити `app-a` і `app-b` |
| **ЛР3. Доступ** | | |
| О3.1 Вхід | `application/web/auth.py`: scrypt, у БД лише хеш токена | `web3-access` |
| О3.2 Доступ до об'єктів | `application/web/bookings.get_own`, `presentation/web/dependencies.py` | `web3-access` |
| О3.3 Захист від чужих сайтів | `presentation/web/browser_guard.py` | `web3-access`, [evil-origin](tools/evil-origin/index.html) |
| О3.4 Доступ у клієнті | [app.js](client/js/app.js) | вручну: чуже бронювання, закриття типу |
| **ЛР4. Асинхронна операція** | | |
| О4.1 Операція 202 | `application/web/prepayments.py` | `web4-prepayment` |
| О4.2 Outbox і публікатор | `repositories/outbox.py`, `processes/publisher.py` | `web4-prepayment` |
| О4.3 Обробник | `processes/worker.py`, `infrastructure/payment_gateway.py` | `web4-prepayment` |
| О4.4 Керовані відмови | `processes/publisher.py`, `processes/worker.py` | `web4-prepayment` |
| О4.5 Опитування в клієнті | [api.js](client/js/api.js) | вручну: кнопка передоплати |
| **ЛР5. Сповіщення наживо** | | |
| О5.1 Квиток WebSocket | `application/web/auth.py`, `presentation/gateway/routes.py` | `web5-notifications` |
| О5.2 Два шлюзи | `processes/gateway.py`: окрема група Kafka в кожного | `web5-notifications` |
| О5.3 Стрічка | `application/web/notifications.py`: позиції без пропусків | `web5-notifications` |
| О5.4 Клієнт | [notifications.js](client/js/notifications.js) | вручну |
| **ЛР6. Зміна системи** | | |
| О6.1 Запланована зміна | міграції 008–012, `application/shared/packages.py` | `web6-rolling-update`, `web6-rollback-boundary` |
| О6.2 Сумісність | [contracts/compat](contracts/compat) | `web6-compatibility` |
| О6.3 Коректне завершення | `presentation/common/lifecycle.py` | `web6-shutdown` |
| О6.4 Оновлення під навантаженням | [nginx.conf](deploy/nginx/nginx.conf), [web_update.py](experiments/web_update.py) | `web6-rolling-update` |

**Рішення, які варто пояснити**

- **Чому блокування рядків (О2.1).** Бронювання змінює кілька ночей, і відмова має назвати, які саме недоступні. `FOR UPDATE` дає перевірку й зміну одним кроком без повторів, яких потребує `SERIALIZABLE`. Однаковий порядок блокувань усуває взаємне блокування, а `CHECK (available >= 0)` – другий рубіж.
- **Де токен (О3.3).** У `sessionStorage`: браузер не додає його до запитів сам, тому чужа форма не діє від імені гостя. Ціна – токен доступний скрипту сторінки, тож клієнт не вставляє дані як HTML.
- **WebSocket через nginx (О5.2).** `Upgrade $http_upgrade`, `Connection "upgrade"`, `proxy_read_timeout 60s`; сервер надсилає ping кожні 20 с.

#### Зміна системи: версії N і N+1

Версія N (образ `hotels-web:v1`, git‑тег `v1`) не має пакетів послуг. Версія N+1 додає сніданок, трансфер тощо з окремою ціною.

| Крок | Дія | Чи можна повернути N |
|---|---|---|
| 1 | міграції 008–010: нові таблиці, `booking.packages` допускає NULL, індекси без блокування записів | так |
| 2 | поступова заміна екземплярів N → N+1 | так |
| 3 | `service_packages backfill` порціями по 500 рядків | так |
| 4 | `service_packages on` – прапорець функції | так; N не покаже вже замовлені пакети, але дані збережуться |
| 5 | **міграція 011**: `packages` обов'язкове | **ні**: N не може створити бронювання |
| 6 | міграція 012: `NOT NULL` | ні |

Щоб повернути N після 011, треба зняти обмеження: `ALTER TABLE booking DROP CONSTRAINT booking_packages_required` (після 012 – `ALTER COLUMN packages DROP NOT NULL`).

| Сумісність | Сервер або обробник N | Сервер або обробник N+1 |
|---|---|---|
| Клієнт N | ✓ | ✓ нове поле запиту необов'язкове, нові поля відповіді він ігнорує |
| Клієнт N+1 | ✓ пакетів не видно | ✓ |
| Подія схеми 1 | ✓ | ✓ без пакетів |
| Подія схеми 2 | ✓ зайве поле ігнорується | ✓ |
| Схема БД 008–010 | ✓ | ✓ |
| Схема БД 011–012 | ✗ лише читання | ✓ |

### 6.2. Розподілені та паралельні обчислення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| **ЛР1. Черга й спільний ресурс** | | |
| О1.1 Приймання 202 | `presentation/dpc/channel_bookings.py` | `dpc1-queue` |
| О1.2 Обмежена черга | `application/dpc/channel_queue.py` | `dpc1-queue` |
| О1.3 Рівно `WORKERS` | `channel_queue.WorkerPool` | `dpc1-queue` |
| О1.4 Захист ресурсу | `application/shared/reservation.py` | `dpc1-resource` |
| О1.5 Час і метрики | `application/dpc/channel_timing.py`, `GET /metrics` | `dpc1-queue` |
| **ЛР2. Паралельне інтегрування** | | |
| О2.1 Розрахунок | `domain/integration.py`, `application/dpc/integration.py` | `dpc2-accuracy` |
| О2.2 Точність | `domain/occupancy.py` | `dpc2-accuracy` |
| О2.3 Прискорення | `POST /v1/compute` | `dpc2-speedup` |
| О2.4 Спільна сума | `infrastructure/compute_processes.py`: режими `none`, `lock`, `local` | `dpc2-shared-sum` |
| **ЛР3. Ray** | | |
| О3.1 Задачі Ray | `infrastructure/ray_executor.py`, `effect_receiver.py` | `dpc3-lost-ack` |
| О3.2 Ліміт задач | `IN_FLIGHT_LIMIT` | `dpc3-in-flight` |
| О3.3 Атомарний ефект | `application/dpc/channel_effects.py`, таблиця `booking_effect` | `dpc3-lost-ack` |
| О3.4 Відмова після ефекту | `after_effect_before_ack` | `dpc3-lost-ack` |
| **ЛР4. Spark** | | |
| О4.1 Дані | [generate_history.py](tools/generator/generate_history.py): 1 000 000 рядків, 30 % в одному готелі | `dpc4-report` |
| О4.2 Звіт через API | [occupancy_report.py](analytics/jobs/occupancy_report.py), [runner.py](analytics/runner.py) | `dpc4-report` |
| О4.3 Еталон без Spark | `domain/occupancy_report.py` | `dpc4-report` |
| О4.4 План і перекіс | параметри `broadcast`, `skew_join` | `dpc4-report` |
| О4.5 Втрата виконавця | Spark повторює втрачені задачі | `dpc4-worker-crash` |
| **ЛР5. Потік подій** | | |
| О5.1 Повтори й запізнення | [generate_events.py](tools/generator/generate_events.py) | `dpc5-recovery` |
| О5.2 Вікна за часом події | [stream.py](analytics/jobs/stream.py) | `dpc5-recovery` |
| О5.3 Допустиме запізнення | `WATERMARK_MINUTES` | `dpc5-watermark` |
| О5.4 Відновлення | checkpoint і upsert за ключем вікна | `dpc5-recovery` |
| О5.5 Пакетне порівняння | `domain/stay_panel.py`, `GET /v1/panel/batch` | `dpc5-recovery` |
| **ЛР6. Координація** | | |
| О6.1 Роль через оренду | `application/dpc/leadership.py`, `processes/coordinator.py` | `dpc6-failover` |
| О6.2 Перевірка покоління | `application/dpc/room_allocation.py` | `dpc6-fencing` |
| О6.3 Пауза й історія | `GET /v1/history`, `GET /v1/history/check` | `dpc6-fencing` |

**Черга ЛР1.** Примітив синхронізації – `asyncio.Queue`; місце в ній резервується до запису в базу, без `await` між перевіркою та зміною. Коли черга порожня, обробник чекає у `get()` на future й не споживає процесор. Перцентилі в `/metrics` пораховано для трьох інтервалів одного запиту: очікування в черзі, оброблення й очікування першого читання результату. Це не час відповіді HTTP.

**Схема розрахунку ЛР2**

```mermaid
flowchart LR
    s["Поділ [0, n)<br/>на p частин"] --> p1["Процес 1<br/>локальна сума"] --> m["fsum за порядком частин<br/>× h"]
    s --> p2["Процес …"] --> m
    s --> p3["Процес p"] --> m
```

Послідовні частини – поділ, запуск процесів і злиття. Межа похибки методу: `L·h²/24·max|n″|` для середніх прямокутників, удвічі більша для трапецій, `L·h⁴/180·max|n⁗|` для Сімпсона. На повному році метод точний майже одразу, бо функція періодична, тому точність досліджено на проміжку `[0; 100]`.

**Фіналізація вікон ЛР5.** Вікно з'являється у `GET /v1/panel`, коли watermark (найпізніша подія мінус допустиме запізнення) пройшов його кінець. Останні вікна скінченного набору закриває подія `tick`: вона лише просуває час і не є заїздом.

## 7. Досліди

Умови, очікування й результати всіх 24 дослідів – в [experiments/README.md](experiments/README.md), виміряні дані – в [experiments/results](experiments/results). Числа отримано на Intel Core i7‑12650H (6 швидких і 4 ощадні ядра), Docker 7,6 ГБ.

| Питання | Результат | Дослід |
|---|---|---|
| Чи можна продати останній номер двічі? | ні: 10 раундів по 20 одночасних запитів, щоразу 1 переможець | `web2-race` |
| Чи списуються гроші двічі після аварії? | ні: 1 списання в кожному випадку | `web4-prepayment` |
| Чи помітне оновлення під навантаженням? | 19 515 запитів, технічних помилок 0 | `web6-rolling-update` |
| Що робить черга, коли заповнена? | відповідає 429; `/health` p95 15,5 мс | `dpc1-queue` |
| Яке прискорення дають процеси? | 1,86 / 3,12 / 4,37 раза на 2 / 4 / 8 процесах | `dpc2-speedup` |
| Чи збігається звіт Spark з еталоном? | так, 5000 рядків із 1 000 000 бронювань, також після втрати виконавця | `dpc4-report`, `dpc4-worker-crash` |
| Чи рахує потік заїзди двічі після `kill`? | ні: 14 486 унікальних із 15 181 події | `dpc5-recovery` |
| Коли роль переходить після аварії? | через 4,0–5,2 с за TTL 5 с | `dpc6-failover` |
| Чи запише старий власник після паузи? | ні; без перевірки покоління в номері двоє гостей | `dpc6-fencing` |

### Порівняльні режими

| Режим | Як увімкнути |
|---|---|
| Без захисту інваріанта | `RESOURCE_PROTECTION=off`, лише тип `sandbox-race` |
| Без перевірки покоління | `FENCING=off`, лише тип `sandbox-fence` |
| Пул ЛР1 замість Ray | `EXECUTION=local` |
| Спільна сума без замка й із ним | `POST /v1/compute`, `"mode": "none"` або `"lock"` |
| Сервер попередньої версії | `APP_TAG=v1` |

## 8. Межі гарантій і керовані відмови

Відмову вмикає файл‑прапорець, який процес забирає один раз; після неї контейнер перезапускається сам. У журналі з'являється подія `fault.hit` із назвою місця.

```powershell
docker compose exec app-a touch /faults/after_commit_before_response
```

| Місце | Процес | Що відбувається після відмови |
|---|---|---|
| `after_commit_before_response` | `app-a`, `app-b` | повтор із тим самим ключем повертає збережену відповідь |
| `publisher_before_send` | `publisher` | подія лишається в `outbox` і надсилається після перезапуску |
| `after_external_before_commit` | `worker` | подія приходить знову, симулятор за тим самим ключем не списує вдруге |
| `after_effect_before_ack` | `ray-worker` | Ray повторює задачу, `booking_effect` повертає збережене рішення |

**Чого система не гарантує**

- **Доставка** подій – щонайменше один раз; «рівно один раз» стосується лише ефекту в PostgreSQL.
- **Одна передоплата** тримається на тому, що платіжний шлюз розпізнає повторний ключ.
- **Черга `api` живе в пам'яті.** Після зупинки чи аварії незавершені запити отримують стан `failed` під час наступного запуску; канал надсилає їх знову з новим `request_id`.
- **Подія, оброблення якої падає п'ять разів поспіль**, відкладається: `worker` пише в журнал `event.set_aside` з темою, партицією та позицією й переходить до наступної. Автоматично її не повторюють.
- **Технічні рядки** `worker` видаляє порціями: опубліковані події `outbox` через добу, позначки `processed_message` через 30 днів. Kafka зберігає повідомлення до 14 днів, тож позначка переживає своє повідомлення.
- **Неповні події заїзду** (без ідентифікатора, готелю чи часу) потік і пакетна панель пропускають.
- **PostgreSQL, Kafka та etcd мають по одному вузлу**: їхню втрату система не переживає без відновлення диска.
- **Оренда сама не захищає ресурс**: призупинений власник може вважати себе чинним. Захищає перевірка покоління в тій самій транзакції, що й запис.
- **Події, пізніші за watermark**, потік відкидає; їх видно лише в розрахунку з більшим допуском.
- **Docker Desktop.** Коли контейнери запускаються один за одним, порти хоста можуть завмерти приблизно на 30 с; мережа Compose при цьому працює. Досліди DPC у такому разі повторюють читання.
- **Перевірено на одному комп'ютері.** Розриви мережі між вузлами не досліджено.

## 9. Внесок і використані рішення

Проєкт виконав Горохов Артем.

З [каркасів курсів](LICENSE-course-kits) (ліцензія MIT, A. Kovtunenko) узято й перероблено під тему: заготовки Compose і nginx, виконавець міграцій, симулятор зовнішньої системи, генератори даних, сторінку чужого сайту та `spark_stages.py`. Доменну модель, схему, обидва API, клієнт, обробники, розрахунки, звіт, потік, координацію й досліди створено в проєкті.

| Рішення | Версія | Для чого |
|---|---|---|
| Python, FastAPI, Pydantic, Uvicorn | 3.14, 0.168, 2.14, 0.58 | HTTP і WebSocket, перевірка даних |
| PostgreSQL, psycopg | 17.11, 3.3 | дані, транзакції, пул з'єднань |
| Kafka, aiokafka | 4.3, 0.15 | події та сповіщення |
| nginx | 1.31 | балансування, повтор на іншому екземплярі |
| Ray | 2.59 | виконання повільних викликів |
| Spark (PySpark) | 4.2 | звіт і потік |
| etcd | 3.7 | оренда ролі, покоління |
| HTTPX, PyArrow, py-spy | 0.29, 27, 0.4 | HTTP‑клієнт, Parquet, профілювання |
| pytest, ruff, Redocly CLI | | тести, стиль, перевірка контрактів |
