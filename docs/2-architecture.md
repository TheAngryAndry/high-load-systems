# ДЗ 2. Онлайн-покер: контейнеры, контракты и нагрузка

26 ноября 2026 · Тема №29 · Срок сдачи: 4 декабря 2026.

## 1. Исходные требования и изменения относительно ДЗ 1

Основа — [требования](1-requirements.md), исходник задания — [DZ2.pdf](../DZ2.pdf). Это проект системы No-Limit Texas Hold’em, а не отчёт об уже работающем сервисе. Сохраняются пять сценариев, 23 ФТ, ограничения 6 игроков/4 PvP стола, кошелёк, покупки фишек, реклама, переводы, учебный стол и все численные НФТ ДЗ 1. Вывод денег отсутствует.

Изменения и дополнения выписаны явно:

1. Документ ДЗ 1 размещён по требуемому пути `docs/1-requirements.md`. Добавлен раздел 7: суточная/средняя нагрузка, коэффициент пика, размеры, кэш и хранение. Ранее отсутствовавшие покупки, реклама, переводы и служебные запросы включены в расчёт.
2. Непроверенная фраза о возможном внешнем LLM API устранена в пользу действующего ограничения проекта: self-hosted, без внешнего fallback. Модель/GPU и качество ещё не проверены.
3. Уточнён транспорт: пользовательские команды — HTTP, события игры — WebSocket, ответы наставника — SSE. Это позволяет отдельно специфицировать HTTP и сообщения, сохраняя двунаправленное соединение/heartbeat. gRPC используется между собственными Rust-процессами.
4. Для ДЗ 2 Kafka переносит только завершённые раздачи `HandClosed`, необходимые истории/replay; не каждый ход. Ledger, прогресс и подтверждения хода остаются в PostgreSQL. Более широкий аналитический поток старого архитектурного наброска отложен до обоснованной задачи. Дополнительный OLAP-сервис не нужен для пяти сценариев.
5. Внешние payment-provider/ad-provider ещё не выбраны. Их спецификации задают требования к адаптеру/провайдеру, а не документируют выдуманную действующую интеграцию. Реальные оплаты не подключались.

Все значения LOAD/TRAFFIC, размеры записи, hit ratio и ёмкость — расчётные допущения. Показатели SLO — цели. Условия сети и отдельные профили пика/всплеска/восстановления из ДЗ 1 сохраняются.

## 2. C4 Container

Один Rust workspace с отдельными процессами gateway, game, coach и worker. В game одинаковый движок, отдельные лимиты CPU/памяти/пулов БД для PvP и обучения; боты — Rust-стратегии внутри учебного game, не LLM. У контейнеров M1–M13 обозначают точки измерения METRICS. Прямоугольники postgres/kafka/object-store — логические кластеры, их реплики не самостоятельные C4-контейнеры. Роли человека действуют через web; модератор и оператор имеют отдельные права.

```mermaid
flowchart TB
  web["web · M1<br/>React / TypeScript<br/>Игрок, гость, поддержка, оператор"]
  pay["payment-provider · M12<br/>Внешний HTTPS API<br/>Оплата и подтверждения"]
  ad["ad-provider · M13<br/>Внешний HTTPS API<br/>Просмотр и подтверждения"]
  subgraph poker["Граница системы онлайн-покера · собственная инфраструктура в РФ"]
    ingress["ingress · M2<br/>HAProxy<br/>TLS, балансировка, лимиты"]
    gateway["gateway · M3<br/>Rust / Axum<br/>Сессии, API, кошелёк, персональные потоки"]
    game["game · M4<br/>Rust / Tokio / Tonic<br/>Actors столов, правила, боты, fencing"]
    coach["coach · M5<br/>Rust / Tonic<br/>Разрешённый контекст, уроки, проверка текста"]
    inference["inference · M6<br/>Собственный HTTP адаптер + кандидат vLLM<br/>Self-hosted генерация, отдельный GPU-пул"]
    worker["worker · M7<br/>Rust<br/>Outbox, история, сверка, backup"]
    postgres[("postgres · M8<br/>PostgreSQL<br/>Кошелёк, игра, прогресс, outbox, история")]
    redis[("redis · M9<br/>Redis<br/>Кэш лобби до 2 с")]
    kafka[("kafka · M10<br/>Kafka<br/>hand-closed.v1, replay")]
    objects[("object-store · M11<br/>S3-compatible<br/>Зашифрованные копии, WAL, manifests")]
  end
  web -->|"1 · HTTP / WSS / SSE"| ingress
  ingress -->|"2 · HTTP / WSS / SSE"| gateway
  gateway -->|"3 · RESP/TLS"| redis
  gateway -->|"4 · SQL/TLS"| postgres
  gateway <-->|"5 · gRPC unary / stream"| game
  game -->|"6 · SQL/TLS"| postgres
  gateway -->|"7 · gRPC stream / cancel"| coach
  coach -->|"8 · gRPC training view"| game
  coach -->|"9 · SQL/TLS"| postgres
  coach -->|"10 · HTTPS SSE / cancel"| inference
  worker -->|"11 · SQL/TLS"| postgres
  worker -.->|"12 · publish"| kafka
  kafka -.->|"13 · consume"| worker
  worker -->|"14 · replication protocol"| postgres
  worker -->|"15 · S3 HTTPS"| objects
  gateway -->|"16 · HTTPS"| pay
  pay -->|"17 · webhook HTTPS"| ingress
  gateway -->|"18 · HTTPS"| ad
  ad -->|"19 · webhook HTTPS"| ingress
  worker -->|"20 · HTTPS reconciliation"| pay
  worker -->|"21 · HTTPS reconciliation"| ad
```

Сплошная связь — синхронный вызов или уже открытый поток; ответ возвращается по той же связи. 5d — сообщения по созданному через 5c stream, а не отдельное RPC на каждый event. Пунктир — Kafka вне пути ответа. 3b, 11–15, 20–21 обслуживают фоновые задачи; синхронные вызовы там тоже имеют таймауты. Буква в таблицах различает операции одной связи. RPS потоков означает установления либо сообщения, явно указанные в строке.

В ingress минимум две реплики; при потере соединения клиент переподключается. PostgreSQL: primary и две реплики в разных зонах основного региона, synchronous commit с подтверждением хотя бы одной другой зоны; promotion только с доказанным наличием подтверждённого WAL и fencing прежнего primary. Если quorum недоступен, запись приостанавливается, а не подтверждается асинхронно. Тёплая региональная реплика принимает WAL асинхронно, допустимый возраст replay ≤5 минут. Конкретный orchestrator/consensus и HA точки входа требуют выбора и испытаний; один локальный PostgreSQL не доказывает эти гарантии. Технологии — кандидаты к реализации, не развёрнутая инфраструктура.

Доступ к ledger общий транзакционный: game изменяет фишки при игре, gateway при переводах/начислениях, но блокировки и инварианты едины. Kafka не подтверждает ход. Coach не имеет API совершения хода и не читает сырое состояние/колоду. Тексты уроков и веса входят в версионированные deployment artifacts; во время пользовательского запроса не скачиваются. Наблюдаемость показана точками, её scrape/log транспорт не входит в пользовательский LOAD.

## 3. TRACE: сценарии от запроса до хранения

В пределах строки с несколькими связями последовательность указана явно. `||` означает параллельно, не сумму задержек. Все ответы идут обратно по входным связям, не создавая новых номеров.

### S1. Лобби, выбор урока, вход

| Шаг | Связь | Операция | Данные |
| --- | --- | --- | --- |
| 1 | 1d →2d | listLobby | Фильтры, cursor, limit≤50 |
| 2 | 4a →3a | Q_Auth, GetLobby | Сессия при наличии; нормализованный ключ |
| 3, только miss 10% | 4b | Q_Lobby | SQL snapshot, source_at; индекс blinds/table_id |
| 4 | 2d →1d | Ответ Lobby | До 20 KiB; возраст источника≤2 с |
| 5, после ответа при miss | 3b | SetLobby | TTL остаток от source_at, не новый TTL с момента записи |
| Альтернатива выбора урока | 1e →2e →4a | listLessons | Версионированный каталог/карточки в artifact gateway, БД не нужна после auth |
| Альтернатива регистрации/входа/выхода | 1a–c →2a–c →4d | register/login/logout, Q_Register/Q_Login/Q_Logout | Account/session/стартовый грант; эмиссия и запись результата атомарны |

### S2. Место, стек, выход, учебная сессия

| Шаг | Связь | Операция | Данные |
| --- | --- | --- | --- |
| 1 | 1f или 1g →2f или 2g | tableCommand / createTraining | Ключ, epoch, ожидаемая версия, сумма либо lesson/bots |
| 2 | 4a →5e | Q_Auth, Game.Execute | Сессия; маршрутизация к единственному владельцу table_id |
| 3 | 6d | Q_Apply (Q_UpdateState и связанные запросы) | Блокировка аккаунта/стола/кошелька; проверка лимита 4 PvP OR 1 training, свободного места, buy-in 50–100 BB, неотрицательного остатка |
| 4 | 5e →2f/g →1f/g | CommandResult | Только после synchronous commit; leave во время раздачи возвращает pending_exit |
| 5, после ответа при join/create | 5c | Game.Subscribe | Персональный stream от подтверждённой версии, окно replay исключает пропуск |
| 6, после расчёта раздачи | 6d →5d →2ae →1ae | Q_Apply cashout, TableEvent | Возврат остатка входит в транзакцию settlement; ≤1000 ms после расчёта; не ждёт Kafka |
| Учебная ветка | Те же 1g/2g/5e/6d | CREATE_TRAINING; pause/reset/close через tableCommand | Стек только в training state, без ledger/кошелька; нет таймера, expires_at от последнего действия ученика |

Sit-out, пополнение и закрытие не удаляют незавершённую раздачу: выполняется текущая игра, возврат после settlement. Автоматический sit-out после двух timeout и возврат через 120 с — внутренние команды I, тот же fencing/ledger путь.

### S3. Ход, рассылка, боты и наставник

| Шаг | Связь | Операция | Данные |
| --- | --- | --- | --- |
| 1 | 1h →2h →4a | act, Q_Auth | request_id/table/hand/turn/epoch/version |
| 2 | 5a →6a | Game.Execute, Q_Apply | Правила, порядок, исход turn; состояние, ledger, результат; при конце раздачи hands+outbox в той же транзакции |
| 3 | 5a →2h →1h | CommandResult | ACK инициатору после commit |
| 4, параллельно ACK после commit | 5d →2ae →1ae | TableEvent / sendTableUpdate | До 6 персональных delta, другие игроки не получают чужие закрытые карты |
| 5, после ответа, при hand close | 11a →12 →11b | Q_ClaimOutbox, publishHandClosed, Q_AckOutbox | HandClosed без карт; key=table_id; возможны дубли |
| 6, после ответа | 13 →11c | consumeHandClosed, Q_Project | Inbox+собственные виды истории атомарно, потом commit offset |
| Боты/таймеры | 6a →5d →2ae →1ae | Тот же Q_Apply, без входного HTTP | B, I, TI; локальная Rust-стратегия видит только свои разрешённые карты |
| Наставник 1 | 1w →2w →4a →7a | explain, Coach.Explain | Только собственный training; 1 active, ≤6/min |
| Наставник 2, параллельно | 8 ||9a | Game.GetTrainingView; Q_Context/Q_Progress | Allowlist состояния/численных фактов + свой диалог/прогресс |
| Наставник 3 | 9b →10a | Q_DialogueStart; generate | Дедупликация до GPU; контекст≤4096 токенов, нет колоды/seed/скрытых карт |
| Наставник 4, streaming | 10a →7a →2w →1w | Token →Chunk →Explanation | Проверка текста и текущей версии через уже получаемые game events; первый полезный текст — TTFT |
| Наставник 5 | 8 →9b →7a →2w →1w | Проверка версии; Q_DialogueFinish; done | Полный ответ считается успешным после сохранения диалога и валидации |
| Отмена / новая версия / разрыв | 1x →2x →7b →10b | cancelExplanation, Coach.Cancel, cancel | UI немедленно скрывает старый ответ; при разрыве stream отмена также инициируется сервером |

Выбор pause/card при отказе inference остаётся доступным, но не улучшает LLM availability. Для stale потока не выполняется скрытая повторная генерация. Подсказка никогда не выполняет Game.Execute.

### S4. Восстановление всех столов

| Шаг | Связь | Операция | Данные |
| --- | --- | --- | --- |
| 1 | 1i →2i →4a | restore + авторизация | После TCP/TLS; request_id, last_versions |
| 2 | 4e | Q_Connect | Атомарно увеличить connection_epoch, прочитать все table_id; старый epoch больше не может commit |
| 3, параллельно для ≤4 столов | 5b →6b | RestoreTable, Q_Restore/Q_Replay | Snapshot+replay согласованной версии; при failover game восстанавливает actor из durable state |
| 4, параллельно для тех же столов | 5c | Subscribe(after_version) | Gateway начинает буферизовать события до HTTP ответа; gap требует нового restore |
| 5 | 2i →1i | Restored | До 128 KiB суммарно; single-use stream ticket 30 с |
| 6 | 1ac →2ac | openEvents | Upgrade WSS по ticket, передать буфер; события из 5d через 2ae/1ae |
| 7, постоянно | 1ad →2ad и обратно | receivePing/sendPong | Раз в 25 с; bounded buffer, stale epoch закрывает соединение |

Учебная сессия восстанавливается до 30 минут бездействия; истёкший PvP turn не возобновляется, buy-in не повторяется. Смена владельца стола/primary требует fencing до выдачи нового epoch. При потере согласованного состояния таймер приостанавливается; пауза расходует доступность.

### S5. Баланс, история, начисления, переводы и прогресс

| Шаг | Связь | Операция | Данные |
| --- | --- | --- | --- |
| Чтение 1 | 1j–o →2j–o →4a →4c | getBalance/listLedger/listHistory/getHand/getPurchase/getProgress | Только свои записи; balance/progress с primary; история с projected_at/delayed |
| Грант/перевод 1 | 1r/s →2r/s →4a →4f | claimGrant/transfer | Одна транзакция, сортированный lock двух аккаунтов, суммы, ledger и key result |
| Прогресс | 1p/q →2p/q →4a →4f | saveProgress/resetProgress | Сервер проверяет exercise_id, сам определяет correct/assisted; reset идемпотентен |
| Каталог | 1t →2t →4a →4c | listPackages | Цена и количество до оплаты |
| Покупка/реклама 1 | 1u/v →2u/v →4a →4g | createPurchase/createAdView; Q_CreateProvider | Сохранить pending и server quote, не кредитовать кошелёк |
| Покупка/реклама 2 | 16a или 18a →4g | createCheckout/createView; Q_ProviderURL | operation_id стабилен при повторе; сохранить URL; ответ клиенту pending |
| Позднее, отдельный вход | 17 →2af или 19 →2ag | paymentWebhook/adWebhook | Проверить HMAC, timestamp и hash event; запрос браузера не доказательство оплаты/просмотра |
| Callback проверка | 16b или 18b →4h | getStatus; Q_Receipt | Сопоставить provider reference, сумму/валюту/владельца; credit+ledger+receipt+status атомарно; повтор без новой эмиссии |
| Сверка, после ответа/DR | 20 ||21, затем 11d | listEvents, Q_Receipt | Cursor и overlap, заново применить недостающие verified receipts, тот же уникальный operation_id |
| История после hand close | 11a →12 →13 →11c | HandClosed →Q_Project | См. S3; история≤2 с p99, после 5 с видимый delayed |
| Служебные действия | 1y/z/aa →2y/z/aa →4a →4f или 5e→6d /4c | moderate/drainTable/listAudit | Роль из сессии, audit в той же транзакции; нельзя менять исход раздачи |

Резервное копирование обслуживает S2–S5 независимо от ответов: 14a→15a, manifest после блоков; проверка 15c→15b, восстановление 15b→14b только в изолированный target. Повтор платежа при timeout запрашивает прежний результат, не создаёт новую покупку. При reversal не выполняется безусловное списание уже потраченных фишек: запись в аудит, ограничение аккаунта и разбор поддержки; денежный refund выполняет провайдер, API вывода нет.

## 4. CONTRACTS

Полные спецификации: [gateway HTTP](../api/gateway.openapi.yaml), [gateway WS](../api/gateway.asyncapi.yaml), [game gRPC](../api/game.proto), [coach gRPC](../api/coach.proto), [inference HTTP](../api/inference.openapi.yaml), [worker Kafka](../api/worker.asyncapi.yaml), [payment-provider](../api/payment-provider.openapi.yaml), [ad-provider](../api/ad-provider.openapi.yaml). Хранилища: [postgres](../db/postgres.sql), [redis](../db/redis.md), [object-store](../db/object-store.md). У каждой операции есть x-scenarios или комментарий; схемы событий закрыты для произвольных полей.

Ошибки в колонке «для повтора» обозначают семантическую допустимость. Фактическое число попыток задаёт BUDGET: по умолчанию одна, без скрытого retry. Повтор команды после потери ACK — новый клиентский запрос с прежним ключом и новым deadline. Перед повтором проверяется возраст ключа; после 35 суток старый UUIDv7 отвергается, поэтому удаление idempotency record не позволяет повторно списать фишки. Финансовые provider references уникальны весь срок журнала. Неизвестный исход COMMIT не превращается в безусловный rollback бизнес-операции.

Подписка/доставка at-least-once может дать дубли; клиент принимает только следующую version, gap →restore. Это не exactly-once транспорт. Kafka consumer commit после транзакции inbox/projection. Фоновые повторения имеют backoff/jitter 100–1000 ms, ≤3 попыток за проход, затем возврат в durable очередь; срок ожидания растит lag/SLO ошибки. Нет бесконечной in-memory очереди. Worker admission: ≤100 событий/batch, ≤8 backup chunks одновременно; Game mailbox≤256/стол, WS≤256/соединение, inference queue≤16 и ≤2 с.

<!-- generated:contracts -->
| Связь | Откуда → куда | Протокол / тип | Операция / спецификация | Идемпотентность | Ошибки для повтора | Без повтора |
| --- | --- | --- | --- | --- | --- | --- |
| 1a | web → ingress | HTTP sync | `register` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1b | web → ingress | HTTP sync | `login` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1c | web → ingress | HTTP sync | `logout` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1d | web → ingress | HTTP sync | `listLobby` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1e | web → ingress | HTTP sync | `listLessons` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1f | web → ingress | HTTP sync | `tableCommand` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1g | web → ingress | HTTP sync | `createTraining` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1h | web → ingress | HTTP sync | `act` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1i | web → ingress | HTTP sync | `restore` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1j | web → ingress | HTTP sync | `getBalance` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1k | web → ingress | HTTP sync | `listLedger` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1l | web → ingress | HTTP sync | `listHistory` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1m | web → ingress | HTTP sync | `getHand` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1n | web → ingress | HTTP sync | `getPurchase` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1o | web → ingress | HTTP sync | `getProgress` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1p | web → ingress | HTTP sync | `saveProgress` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1q | web → ingress | HTTP sync | `resetProgress` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1r | web → ingress | HTTP sync | `claimGrant` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1s | web → ingress | HTTP sync | `transfer` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1t | web → ingress | HTTP sync | `listPackages` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1u | web → ingress | HTTP sync | `createPurchase` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1v | web → ingress | HTTP sync | `createAdView` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1w | web → ingress | HTTP sync | `explain` ([файл](../api/gateway.openapi.yaml)) | Да, request_id; повтор присоединяется, новая генерация не запускается | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1x | web → ingress | HTTP sync | `cancelExplanation` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1y | web → ingress | HTTP sync | `moderate` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1z | web → ingress | HTTP sync | `drainTable` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1aa | web → ingress | HTTP sync | `listAudit` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1ab | web → ingress | HTTP sync | `ingestTelemetry` ([файл](../api/gateway.openapi.yaml)) | Нет; повтор задвоит RUM batch, автоматический повтор запрещён | Нет: повтор может задвоить RUM | Любая ошибка; отправить следующий независимый batch |
| 1ac | web → ingress | WSS stream | `openEvents` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1ad | web → ingress | WSS stream | `receivePing/sendPong` ([файл](../api/gateway.asyncapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 1ae | web → ingress | WSS stream | `sendTableUpdate` ([файл](../api/gateway.asyncapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2a | ingress → gateway | HTTP sync | `register` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2b | ingress → gateway | HTTP sync | `login` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2c | ingress → gateway | HTTP sync | `logout` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2d | ingress → gateway | HTTP sync | `listLobby` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2e | ingress → gateway | HTTP sync | `listLessons` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2f | ingress → gateway | HTTP sync | `tableCommand` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2g | ingress → gateway | HTTP sync | `createTraining` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2h | ingress → gateway | HTTP sync | `act` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2i | ingress → gateway | HTTP sync | `restore` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2j | ingress → gateway | HTTP sync | `getBalance` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2k | ingress → gateway | HTTP sync | `listLedger` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2l | ingress → gateway | HTTP sync | `listHistory` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2m | ingress → gateway | HTTP sync | `getHand` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2n | ingress → gateway | HTTP sync | `getPurchase` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2o | ingress → gateway | HTTP sync | `getProgress` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2p | ingress → gateway | HTTP sync | `saveProgress` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2q | ingress → gateway | HTTP sync | `resetProgress` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2r | ingress → gateway | HTTP sync | `claimGrant` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2s | ingress → gateway | HTTP sync | `transfer` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2t | ingress → gateway | HTTP sync | `listPackages` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2u | ingress → gateway | HTTP sync | `createPurchase` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2v | ingress → gateway | HTTP sync | `createAdView` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2w | ingress → gateway | HTTP sync | `explain` ([файл](../api/gateway.openapi.yaml)) | Да, request_id; повтор присоединяется, новая генерация не запускается | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2x | ingress → gateway | HTTP sync | `cancelExplanation` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2y | ingress → gateway | HTTP sync | `moderate` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2z | ingress → gateway | HTTP sync | `drainTable` ([файл](../api/gateway.openapi.yaml)) | Да, ключ + hash + сохранённый результат | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2aa | ingress → gateway | HTTP sync | `listAudit` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2ab | ingress → gateway | HTTP sync | `ingestTelemetry` ([файл](../api/gateway.openapi.yaml)) | Нет; повтор задвоит RUM batch, автоматический повтор запрещён | Нет: повтор может задвоить RUM | Любая ошибка; отправить следующий независимый batch |
| 2ac | ingress → gateway | WSS stream | `openEvents` ([файл](../api/gateway.openapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2ad | ingress → gateway | WSS stream | `receivePing/sendPong` ([файл](../api/gateway.asyncapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2ae | ingress → gateway | WSS stream | `sendTableUpdate` ([файл](../api/gateway.asyncapi.yaml)) | Да, чтение/версия; повторный stream может доставить дубль, дедупликация (table_id,version) | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2af | ingress → gateway | HTTP sync | `paymentWebhook` ([файл](../api/gateway.openapi.yaml)) | Да, provider+event_id и уникальная операция начисления | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 2ag | ingress → gateway | HTTP sync | `adWebhook` ([файл](../api/gateway.openapi.yaml)) | Да, provider+event_id и уникальный view_id | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 3a | gateway → redis | RESP/TLS sync | `GetLobby` ([файл](../db/redis.md)) | Да, чтение | timeout/обрыв/BUSY | NOAUTH/WRONGTYPE/OOM |
| 3b | gateway → redis | RESP/TLS sync | `SetLobby` ([файл](../db/redis.md)) | Да, конечное значение; TTL от source_at | timeout/обрыв/BUSY | NOAUTH/WRONGTYPE/OOM |
| 4a | gateway → postgres | SQL sync | `Q_Auth` ([файл](../db/postgres.sql)) | Да, чтение | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4b | gateway → postgres | SQL sync | `Q_Lobby` ([файл](../db/postgres.sql)) | Да, чтение | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4c | gateway → postgres | SQL sync | `Q_Balance/Q_Ledger/Q_History/Q_Hand/Q_Purchase/Q_Progress/Q_Packages/Q_AuditRead` ([файл](../db/postgres.sql)) | Да, чтение | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4d | gateway → postgres | SQL sync | `Q_Register/Q_Login/Q_Logout` ([файл](../db/postgres.sql)) | Да, ключ + hash + сохранённый результат | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4e | gateway → postgres | SQL sync | `Q_Connect` ([файл](../db/postgres.sql)) | Да, ключ + hash + сохранённый результат | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4f | gateway → postgres | SQL sync | `Q_Transfer/Q_GrantEligibility/Q_SaveProgress/Q_ResetProgress/Q_Moderate` ([файл](../db/postgres.sql)) | Да, ключ + hash + сохранённый результат | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4g | gateway → postgres | SQL sync | `Q_CreateProvider/Q_ProviderURL` ([файл](../db/postgres.sql)) | Да, ключ + hash + сохранённый результат | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 4h | gateway → postgres | SQL sync | `Q_Receipt` ([файл](../db/postgres.sql)) | Да, event_id и operation_id | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 5a | gateway → game | gRPC sync | `Game.Execute` ([файл](../api/game.proto)) | Да, ключ + hash + сохранённый результат | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 5b | gateway → game | gRPC sync | `Game.RestoreTable` ([файл](../api/game.proto)) | Да, чтение | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 5c | gateway → game | gRPC stream | `Game.Subscribe` ([файл](../api/game.proto)) | Да, курсор; возможны дубли событий | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 5d | game → gateway | gRPC stream | `TableEvent` ([файл](../api/game.proto)) | Да, event_id/version на клиенте | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 5e | gateway → game | gRPC sync | `Game.Execute` ([файл](../api/game.proto)) | Да, ключ + hash + сохранённый результат | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 6a | game → postgres | SQL sync | `Q_UpdateState` ([файл](../db/postgres.sql)) | Да, ключ + hash + сохранённый результат | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 6b | game → postgres | SQL sync | `Q_Restore/Q_Replay` ([файл](../db/postgres.sql)) | Да, чтение | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 6c | game → postgres | SQL sync | `Q_TakeOwnership` ([файл](../db/postgres.sql)) | Нет: каждый вызов повышает epoch; при неизвестном исходе перечитать владельца | Не повторять вслепую; проверить owner_id/epoch | Любой неизвестный исход до чтения владельца |
| 6d | game → postgres | SQL sync | `Q_UpdateState` ([файл](../db/postgres.sql)) | Да, ключ + hash + сохранённый результат | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 7a | gateway → coach | gRPC stream | `Coach.Explain` ([файл](../api/coach.proto)) | Да, request_id; не повторять генерацию | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 7b | gateway → coach | gRPC sync | `Coach.Cancel` ([файл](../api/coach.proto)) | Да, конечное состояние | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 8 | coach → game | gRPC sync | `Game.GetTrainingView` ([файл](../api/game.proto)) | Да, чтение + версия | UNAVAILABLE/DEADLINE_EXCEEDED; тот же request_id | INVALID_ARGUMENT/PERMISSION_DENIED/NOT_FOUND/ABORTED/FAILED_PRECONDITION/ALREADY_EXISTS; RESOURCE_EXHAUSTED после паузы |
| 9a | coach → postgres | SQL sync | `Q_Context/Q_Progress` ([файл](../db/postgres.sql)) | Да, чтение | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 9b | coach → postgres | SQL sync | `Q_DialogueStart/Q_DialogueFinish` ([файл](../db/postgres.sql)) | Да, request_id и hash; финал не создаёт новую запись | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 10a | coach → inference | HTTP SSE | `generate` ([файл](../api/inference.openapi.yaml)) | Да по request_id, но генерация не повторяется автоматически | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 10b | coach → inference | HTTP sync | `cancel` ([файл](../api/inference.openapi.yaml)) | Да, конечное состояние | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 11a | worker → postgres | SQL sync | `Q_ClaimOutbox` ([файл](../db/postgres.sql)) | Да, lease; повтор может вернуть новую порцию | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 11b | worker → postgres | SQL sync | `Q_AckOutbox` ([файл](../db/postgres.sql)) | Да, конечное состояние | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 11c | worker → postgres | SQL sync | `Q_Inbox/Q_ClosedHand/Q_ProjectRow` ([файл](../db/postgres.sql)) | Да, inbox+projection атомарно | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 11d | worker → postgres | SQL sync | `Q_Receipt` ([файл](../db/postgres.sql)) | Да, provider+operation_id | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 11e | worker → postgres | SQL sync | `Q_Retention` ([файл](../db/postgres.sql)) | Да по cutoff/ключам; повтор удалит следующую допустимую порцию | 40001/40P01 rollback; 08006/57014 неизвестный исход — тот же ключ | 23505: проверить ключ; 23503/23514/22xxx: исправить |
| 12 | worker → kafka | Kafka async | `publishHandClosed` ([файл](../api/worker.asyncapi.yaml)) | Да для producer session; после crash возможен дубль event_id | Transport/NotEnoughReplicas; backoff 100–1000 ms, затем отложить outbox | Schema/auth/oversize: alert, не пропускать |
| 13 | kafka → worker | Kafka async | `consumeHandClosed` ([файл](../api/worker.asyncapi.yaml)) | Да, inbox + event_id; повтор не меняет историю | Consumer повторно читает непомеченный offset после rollback | Некорректная схема: остановить партицию и alert |
| 14a | worker → postgres | Replication/TLS sync | `ReadBackup` ([файл](../db/object-store.md)) | Да, подтверждённый LSN + timeline | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 14b | worker → postgres | Replication/TLS sync | `RestoreBackup` ([файл](../db/object-store.md)) | Повтор только в изолированный target с manifest/LSN | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 15a | worker → object-store | S3 HTTPS sync | `PutBackup` ([файл](../db/object-store.md)) | Да, immutable key + checksum | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 15b | worker → object-store | S3 HTTPS sync | `GetBackup` ([файл](../db/object-store.md)) | Да, чтение | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 15c | worker → object-store | S3 HTTPS sync | `ListBackups/ExpireBackup` ([файл](../db/object-store.md)) | Да, чтение/версия объекта; только после проверки retention | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 16a | gateway → payment-provider | HTTP sync | `createCheckout` ([файл](../api/payment-provider.openapi.yaml)) | Да, operation_id на стороне провайдера | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 16b | gateway → payment-provider | HTTP sync | `getStatus` ([файл](../api/payment-provider.openapi.yaml)) | Да, чтение | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 18a | gateway → ad-provider | HTTP sync | `createView` ([файл](../api/ad-provider.openapi.yaml)) | Да, operation_id на стороне провайдера | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 18b | gateway → ad-provider | HTTP sync | `getStatus` ([файл](../api/ad-provider.openapi.yaml)) | Да, чтение | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 17 | payment-provider → ingress | HTTP sync | `paymentWebhook` ([файл](../api/gateway.openapi.yaml)) | Да, event_id и уникальная операция начисления | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 19 | ad-provider → ingress | HTTP sync | `adWebhook` ([файл](../api/gateway.openapi.yaml)) | Да, event_id и уникальная операция начисления | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 20 | worker → payment-provider | HTTP sync | `listEvents` ([файл](../api/payment-provider.openapi.yaml)) | Да, чтение; cursor, overlap recovery 5 min | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
| 21 | worker → ad-provider | HTTP sync | `listEvents` ([файл](../api/ad-provider.openapi.yaml)) | Да, чтение; cursor, overlap recovery 5 min | 503/504/обрыв: только с тем же ключом вне текущего deadline | 400/401/403/404/409/410; 429 только после Retry-After |
<!-- /generated:contracts -->

## 5. LOAD и TRAFFIC

Первичные интенсивности и суточные объёмы — [ДЗ 1, раздел 7](1-requirements.md#7-дополнение-для-дз-2-исходные-данные-расчёта). Машиночитаемые множители и размеры — [load-model.json](load-model.json). Формула каждой строки: `Σ(rate сценария × число обращений)`. Для SQL это **транзакции/с**, не число statements: одна Q_Apply включает несколько запросов. Для потоков установления и доставки разделены. Не следует складывать их как число HTTP запросов.

### LOAD

<!-- generated:load -->
| Связь | Средний RPS: расчёт | Пиковый RPS: расчёт | Что учтено |
| --- | --- | --- | --- |
| 1a | `U*0.25` = 1*0.25 = **0.25** | 4*0.25 = **1** | Операции из CONTRACTS; множители сценариев в формуле |
| 1b | `U*0.5` = 1*0.5 = **0.5** | 4*0.5 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 1c | `U*0.25` = 1*0.25 = **0.25** | 4*0.25 = **1** | Операции из CONTRACTS; множители сценариев в формуле |
| 1d | `L` = 700 = **700** | 2 800 = **2 800** | Операции из CONTRACTS; множители сценариев в формуле |
| 1e | `K1` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 1f | `J+T*0.5` = 12.5+2.5*0.5 = **13.75** | 50+10*0.5 = **55** | Операции из CONTRACTS; множители сценариев в формуле |
| 1g | `T*0.5` = 2.5*0.5 = **1.25** | 10*0.5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 1h | `A+H` = 500+5 = **505** | 2 000+20 = **2 020** | Операции из CONTRACTS; множители сценариев в формуле |
| 1i | `R+RT` = 4.25+2.5 = **6.75** | 17+10 = **27** | Операции из CONTRACTS; множители сценариев в формуле |
| 1j | `V*0.4` = 25*0.4 = **10** | 100*0.4 = **40** | Операции из CONTRACTS; множители сценариев в формуле |
| 1k | `V*0.1` = 25*0.1 = **2.5** | 100*0.1 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 1l | `V*0.35` = 25*0.35 = **8.75** | 100*0.35 = **35** | Операции из CONTRACTS; множители сценариев в формуле |
| 1m | `V*0.1` = 25*0.1 = **2.5** | 100*0.1 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 1n | `V*0.05` = 25*0.05 = **1.25** | 100*0.05 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 1o | `PR` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 1p | `PW*0.9` = 2.5*0.9 = **2.25** | 10*0.9 = **9** | Операции из CONTRACTS; множители сценариев в формуле |
| 1q | `PW*0.1` = 2.5*0.1 = **0.25** | 10*0.1 = **1** | Операции из CONTRACTS; множители сценариев в формуле |
| 1r | `G` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 1s | `X` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 1t | `K5` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 1u | `P` = 0.5 = **0.5** | 2 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 1v | `AD` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 1w | `C` = 0.5 = **0.5** | 2 = **2** | SSE полный ответ; TTFT budget 2700 ms |
| 1x | `Z` = 0.05 = **0.05** | 0.2 = **0.2** | Операции из CONTRACTS; множители сценариев в формуле |
| 1y | `D*0.4` = 0.05*0.4 = **0.02** | 0.2*0.4 = **0.08** | Операции из CONTRACTS; множители сценариев в формуле |
| 1z | `D*0.4` = 0.05*0.4 = **0.02** | 0.2*0.4 = **0.08** | Операции из CONTRACTS; множители сценариев в формуле |
| 1aa | `D*0.2` = 0.05*0.2 = **0.01** | 0.2*0.2 = **0.04** | Операции из CONTRACTS; множители сценариев в формуле |
| 1ab | `M` = 125.416667 = **125.416667** | 501.666667 = **501.666667** | Операции из CONTRACTS; множители сценариев в формуле |
| 1ac | `R+RT` = 4.25+2.5 = **6.75** | 17+10 = **27** | Операции из CONTRACTS; множители сценариев в формуле |
| 1ad | `Q` = 301 = **301** | 1 204 = **1 204** | Операции из CONTRACTS; множители сценариев в формуле |
| 1ae | `6*(A+I)+H+B+TI` = 6*(500+250)+5+20+25 = **4 550** | 6*(2 000+1 000)+20+80+100 = **18 200** | Операции из CONTRACTS; множители сценариев в формуле |
| 2a | `U*0.25` = 1*0.25 = **0.25** | 4*0.25 = **1** | Операции из CONTRACTS; множители сценариев в формуле |
| 2b | `U*0.5` = 1*0.5 = **0.5** | 4*0.5 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 2c | `U*0.25` = 1*0.25 = **0.25** | 4*0.25 = **1** | Операции из CONTRACTS; множители сценариев в формуле |
| 2d | `L` = 700 = **700** | 2 800 = **2 800** | Операции из CONTRACTS; множители сценариев в формуле |
| 2e | `K1` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 2f | `J+T*0.5` = 12.5+2.5*0.5 = **13.75** | 50+10*0.5 = **55** | Операции из CONTRACTS; множители сценариев в формуле |
| 2g | `T*0.5` = 2.5*0.5 = **1.25** | 10*0.5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 2h | `A+H` = 500+5 = **505** | 2 000+20 = **2 020** | Операции из CONTRACTS; множители сценариев в формуле |
| 2i | `R+RT` = 4.25+2.5 = **6.75** | 17+10 = **27** | Операции из CONTRACTS; множители сценариев в формуле |
| 2j | `V*0.4` = 25*0.4 = **10** | 100*0.4 = **40** | Операции из CONTRACTS; множители сценариев в формуле |
| 2k | `V*0.1` = 25*0.1 = **2.5** | 100*0.1 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 2l | `V*0.35` = 25*0.35 = **8.75** | 100*0.35 = **35** | Операции из CONTRACTS; множители сценариев в формуле |
| 2m | `V*0.1` = 25*0.1 = **2.5** | 100*0.1 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 2n | `V*0.05` = 25*0.05 = **1.25** | 100*0.05 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 2o | `PR` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 2p | `PW*0.9` = 2.5*0.9 = **2.25** | 10*0.9 = **9** | Операции из CONTRACTS; множители сценариев в формуле |
| 2q | `PW*0.1` = 2.5*0.1 = **0.25** | 10*0.1 = **1** | Операции из CONTRACTS; множители сценариев в формуле |
| 2r | `G` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 2s | `X` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 2t | `K5` = 1.25 = **1.25** | 5 = **5** | Операции из CONTRACTS; множители сценариев в формуле |
| 2u | `P` = 0.5 = **0.5** | 2 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 2v | `AD` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 2w | `C` = 0.5 = **0.5** | 2 = **2** | SSE полный ответ; TTFT budget 2700 ms |
| 2x | `Z` = 0.05 = **0.05** | 0.2 = **0.2** | Операции из CONTRACTS; множители сценариев в формуле |
| 2y | `D*0.4` = 0.05*0.4 = **0.02** | 0.2*0.4 = **0.08** | Операции из CONTRACTS; множители сценариев в формуле |
| 2z | `D*0.4` = 0.05*0.4 = **0.02** | 0.2*0.4 = **0.08** | Операции из CONTRACTS; множители сценариев в формуле |
| 2aa | `D*0.2` = 0.05*0.2 = **0.01** | 0.2*0.2 = **0.04** | Операции из CONTRACTS; множители сценариев в формуле |
| 2ab | `M` = 125.416667 = **125.416667** | 501.666667 = **501.666667** | Операции из CONTRACTS; множители сценариев в формуле |
| 2ac | `R+RT` = 4.25+2.5 = **6.75** | 17+10 = **27** | Операции из CONTRACTS; множители сценариев в формуле |
| 2ad | `Q` = 301 = **301** | 1 204 = **1 204** | Операции из CONTRACTS; множители сценариев в формуле |
| 2ae | `6*(A+I)+H+B+TI` = 6*(500+250)+5+20+25 = **4 550** | 6*(2 000+1 000)+20+80+100 = **18 200** | Операции из CONTRACTS; множители сценариев в формуле |
| 2af | `PC` = 0.5 = **0.5** | 2 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 2ag | `AC` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 3a | `L` = 700 = **700** | 2 800 = **2 800** | h=0.90; средний ответ 0.9×20.480 +0.1×0 ≈18.432 KB |
| 3b | `L*0.1` = 700*0.1 = **70** | 2 800*0.1 = **280** | После ответа, только cache miss |
| 4a | `U*0.25+U*0.5+U*0.25+L+K1+J+T*0.5+T*0.5+A+H+R+RT+V*0.4+V*0.1+V*0.35+V*0.1+V*0.05+PR+PW*0.9+PW*0.1+G+X+K5+P+AD+C+Z+D*0.4+D*0.4+D*0.2+M+R+RT+PC+AC` = 1*0.25+1*0.5+1*0.25+700+1.25+12.5+2.5*0.5+2.5*0.5+500+5+4.25+2.5+25*0.4+25*0.1+25*0.35+25*0.1+25*0.05+2.5+2.5*0.9+2.5*0.1+1.25+1.25+1.25+0.5+2.5+0.5+0.05+0.05*0.4+0.05*0.4+0.05*0.2+125.416667+4.25+2.5+0.5+2.5 = **1 401.516667** | 4*0.25+4*0.5+4*0.25+2 800+5+50+10*0.5+10*0.5+2 000+20+17+10+100*0.4+100*0.1+100*0.35+100*0.1+100*0.05+10+10*0.9+10*0.1+5+5+5+2+10+2+0.2+0.2*0.4+0.2*0.4+0.2*0.2+501.666667+17+10+2+10 = **5 606.066667** | Верхняя оценка: lookup даже для гостя/callback, на практике часть обходится без него |
| 4b | `L*0.1` = 700*0.1 = **70** | 2 800*0.1 = **280** | 90% запросов снимает Redis |
| 4c | `V+PR+K5+D*0.2` = 25+2.5+1.25+0.05*0.2 = **28.76** | 100+10+5+0.2*0.2 = **115.04** | Верхний размер по наиболее крупной истории; все операции имеют одинаковые повторы/бюджет |
| 4d | `U` = 1 = **1** | 4 = **4** | Операции из CONTRACTS; множители сценариев в формуле |
| 4e | `R+RT` = 4.25+2.5 = **6.75** | 17+10 = **27** | Операции из CONTRACTS; множители сценариев в формуле |
| 4f | `X+G+PW+D*0.4` = 1.25+1.25+2.5+0.05*0.4 = **5.02** | 5+5+10+0.2*0.4 = **20.08** | Q_GrantEligibility обозначает всю Q_Grant транзакцию, не один SELECT |
| 4g | `2*(P+AD)` = 2*(0.5+2.5) = **6** | 2*(2+10) = **24** | Две транзакции на создание: pending, затем сохранение provider URL |
| 4h | `PC+AC` = 0.5+2.5 = **3** | 2+10 = **12** | Операции из CONTRACTS; множители сценариев в формуле |
| 5a | `A+H` = 500+5 = **505** | 2 000+20 = **2 020** | Ходы S3; команды жизненного цикла отдельно5e |
| 5b | `R*1.5+RT` = 4.25*1.5+2.5 = **8.875** | 17*1.5+10 = **35.5** | 1.5 стола на PvP аккаунт в среднем, 4 параллельно в худшем случае |
| 5c | `R*1.5+RT+J*0.4+T*0.5` = 4.25*1.5+2.5+12.5*0.4+2.5*0.5 = **15.125** | 17*1.5+10+50*0.4+10*0.5 = **60.5** | Начало stream при восстановлении и новой посадке |
| 5d | `6*(A+I)+H+B+TI` = 6*(500+250)+5+20+25 = **4 550** | 6*(2 000+1 000)+20+80+100 = **18 200** | Сообщения существующего Subscribe, без нового RPC на каждое |
| 5e | `J+T+D*0.4` = 12.5+2.5+0.05*0.4 = **15.02** | 50+10+0.2*0.4 = **60.08** | S2 lifecycle и operator drain |
| 6a | `A+H+B+I+TI` = 500+5+20+250+25 = **800** | 2 000+20+80+1 000+100 = **3 200** | Q_Apply для S3; ledger и hand-close outbox в той же транзакции |
| 6b | `R*1.5+RT` = 4.25*1.5+2.5 = **8.875** | 17*1.5+10 = **35.5** | Одна транзакция consistent snapshot/replay |
| 6c | `0` = 0 = **0** | 0 = **0** | Только failover: до4100/60=68.333 tx/s; сверх восстановлений |
| 6d | `J+T+D*0.4` = 12.5+2.5+0.05*0.4 = **15.02** | 50+10+0.2*0.4 = **60.08** | Q_Apply для S2, account/table/wallet locks |
| 7a | `C` = 0.5 = **0.5** | 2 = **2** | TTFT 2500 ms, полный ответ 29300 ms |
| 7b | `Z` = 0.05 = **0.05** | 0.2 = **0.2** | Операции из CONTRACTS; множители сценариев в формуле |
| 8 | `2*C` = 2*0.5 = **1** | 2*2 = **4** | До generation и перед done; gateway проверяет версию каждого фрагмента по game stream |
| 9a | `C` = 0.5 = **0.5** | 2 = **2** | Одна транзакция чтения |
| 9b | `2*C` = 2*0.5 = **1** | 2*2 = **4** | Операции из CONTRACTS; множители сценариев в формуле |
| 10a | `C` = 0.5 = **0.5** | 2 = **2** | 4096×4 bytes/token вход, 256×16 выход как резерв Unicode/SSE; TTFT 2000 ms |
| 10b | `Z` = 0.05 = **0.05** | 0.2 = **0.2** | Операции из CONTRACTS; множители сценариев в формуле |
| 11a | `E+10` = 16.875+10 = **26.875** | 67.5+10 = **77.5** | Без экономии от batch: один claim/событие +10 пустых poll/s |
| 11b | `E` = 16.875 = **16.875** | 67.5 = **67.5** | Операции из CONTRACTS; множители сценариев в формуле |
| 11c | `E` = 16.875 = **16.875** | 67.5 = **67.5** | Одна Q_Project транзакция с ≤6 персональными представлениями |
| 11d | `2*F` = 2*0.01 = **0.02** | 2*0.01 = **0.02** | Reconcile batch ≤100; идемпотентный повтор уже начисленного без эмиссии |
| 11e | `BC` = 0.016667 = **0.016667** | 0.016667 = **0.016667** | Пакеты ≤1000 строк, ≤1/min в исходной оценке; capacity проверить |
| 12 | `E` = 16.875 = **16.875** | 67.5 = **67.5** | Операции из CONTRACTS; множители сценариев в формуле |
| 13 | `E` = 16.875 = **16.875** | 67.5 = **67.5** | Операции из CONTRACTS; множители сценариев в формуле |
| 14a | `BK` = 0.5 = **0.5** | 4 = **4** | Операции из CONTRACTS; множители сценариев в формуле |
| 14b | `0` = 0 = **0** | 0 = **0** | 0 в обычном режиме; отдельно 4 блока/s при DR/проверке |
| 15a | `BK` = 0.5 = **0.5** | 4 = **4** | Операции из CONTRACTS; множители сценариев в формуле |
| 15b | `BC` = 0.016667 = **0.016667** | 0.016667 = **0.016667** | Проверка 1 блока/min, DR отдельно 4 блока/s |
| 15c | `2*BC` = 2*0.016667 = **0.033333** | 2*0.016667 = **0.033333** | Операции из CONTRACTS; множители сценариев в формуле |
| 16a | `P` = 0.5 = **0.5** | 2 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 16b | `PC` = 0.5 = **0.5** | 2 = **2** | Операции из CONTRACTS; множители сценариев в формуле |
| 18a | `AD` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 18b | `AC` = 2.5 = **2.5** | 10 = **10** | Операции из CONTRACTS; множители сценариев в формуле |
| 17 | `PC` = 0.5 = **0.5** | 2 = **2** | Внешняя доставка до callback не входит в S5 latency |
| 19 | `AC` = 2.5 = **2.5** | 10 = **10** | Внешняя доставка до callback не входит в S5 latency |
| 20 | `F` = 0.01 = **0.01** | 0.01 = **0.01** | Операции из CONTRACTS; множители сценариев в формуле |
| 21 | `F` = 0.01 = **0.01** | 0.01 = **0.01** | Операции из CONTRACTS; множители сценариев в формуле |
<!-- /generated:load -->

### TRAFFIC

Десятичные единицы: 1 MB=1000 KB. Каждая ячейка = RPS из LOAD ×(request KB+response KB)/1000. В ответ stream включён суммарный payload, а не один токен. Оценка 5d/1ae/2ae уже содержит fan-out; множитель 6 повторно не применяется. Максимумы ответа из ДЗ 1 использованы консервативно; размер некоторых транзакций/HTTP-envelope — оценка полей, не измерение. Накладные расходы TCP/TLS, заголовки Kafka, сжатие и повторы нужно измерить отдельно; для NIC/канала поверх таблицы резервируем 30%, это допущение capacity planning.

<!-- generated:traffic -->
| Связь | Запрос + ответ, KB | Откуда размер | Средний MB/s | Пиковый MB/s |
| --- | --- | --- | --- | --- |
| 1a | 0.5 + 0.5 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00025 | 0.001 |
| 1b | 0.5 + 0.5 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.0005 | 0.002 |
| 1c | 0.3 + 0.1 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.0001 | 0.0004 |
| 1d | 0.256 + 20.48 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 14.5152 | 58.0608 |
| 1e | 0.256 + 20.48 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02592 | 0.10368 |
| 1f | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02816 | 0.11264 |
| 1g | 0.512 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00192 | 0.00768 |
| 1h | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 1.03424 | 4.13696 |
| 1i | 1.024 + 131.072 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.891648 | 3.566592 |
| 1j | 0.256 + 0.512 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00768 | 0.03072 |
| 1k | 0.256 + 10.24 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02624 | 0.10496 |
| 1l | 0.256 + 51.2 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.45024 | 1.80096 |
| 1m | 0.256 + 51.2 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.12864 | 0.51456 |
| 1n | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00288 | 0.01152 |
| 1o | 0.256 + 10.24 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02624 | 0.10496 |
| 1p | 2.048 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.006912 | 0.027648 |
| 1q | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000096 | 0.000384 |
| 1r | 0.256 + 0.512 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00096 | 0.00384 |
| 1s | 0.512 + 0.512 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00128 | 0.00512 |
| 1t | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00288 | 0.01152 |
| 1u | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.001152 | 0.004608 |
| 1v | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00576 | 0.02304 |
| 1w | 2.048 + 4.096 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.003072 | 0.012288 |
| 1x | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000019 | 0.000077 |
| 1y | 0.512 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000013 | 0.000051 |
| 1z | 0.256 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000026 | 0.000102 |
| 1aa | 0.256 + 10.24 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000105 | 0.00042 |
| 1ab | 1.024 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.14448 | 0.57792 |
| 1ac | 0.512 + 0.256 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.005184 | 0.020736 |
| 1ad | 0.512 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.asyncapi.yaml | 0.19264 | 0.77056 |
| 1ae | 0 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.asyncapi.yaml | 4.6592 | 18.6368 |
| 2a | 0.5 + 0.5 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00025 | 0.001 |
| 2b | 0.5 + 0.5 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.0005 | 0.002 |
| 2c | 0.3 + 0.1 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.0001 | 0.0004 |
| 2d | 0.256 + 20.48 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 14.5152 | 58.0608 |
| 2e | 0.256 + 20.48 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02592 | 0.10368 |
| 2f | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02816 | 0.11264 |
| 2g | 0.512 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00192 | 0.00768 |
| 2h | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 1.03424 | 4.13696 |
| 2i | 1.024 + 131.072 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.891648 | 3.566592 |
| 2j | 0.256 + 0.512 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00768 | 0.03072 |
| 2k | 0.256 + 10.24 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02624 | 0.10496 |
| 2l | 0.256 + 51.2 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.45024 | 1.80096 |
| 2m | 0.256 + 51.2 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.12864 | 0.51456 |
| 2n | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00288 | 0.01152 |
| 2o | 0.256 + 10.24 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.02624 | 0.10496 |
| 2p | 2.048 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.006912 | 0.027648 |
| 2q | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000096 | 0.000384 |
| 2r | 0.256 + 0.512 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00096 | 0.00384 |
| 2s | 0.512 + 0.512 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00128 | 0.00512 |
| 2t | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00288 | 0.01152 |
| 2u | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.001152 | 0.004608 |
| 2v | 0.256 + 2.048 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00576 | 0.02304 |
| 2w | 2.048 + 4.096 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.003072 | 0.012288 |
| 2x | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000019 | 0.000077 |
| 2y | 0.512 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000013 | 0.000051 |
| 2z | 0.256 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000026 | 0.000102 |
| 2aa | 0.256 + 10.24 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000105 | 0.00042 |
| 2ab | 1.024 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.14448 | 0.57792 |
| 2ac | 0.512 + 0.256 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.005184 | 0.020736 |
| 2ad | 0.512 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.asyncapi.yaml | 0.19264 | 0.77056 |
| 2ae | 0 + 1.024 | ДЗ 1 / верхняя оценка полей api/gateway.asyncapi.yaml | 4.6592 | 18.6368 |
| 2af | 1.024 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000576 | 0.002304 |
| 2ag | 1.024 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00288 | 0.01152 |
| 3a | 0.128 + 18.432 | ДЗ 1 / верхняя оценка полей db/redis.md | 12.992 | 51.968 |
| 3b | 20.608 + 0.016 | ДЗ 1 / верхняя оценка полей db/redis.md | 1.44368 | 5.77472 |
| 4a | 0.128 + 0.256 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.538182 | 2.15273 |
| 4b | 0.256 + 20.48 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 1.45152 | 5.80608 |
| 4c | 0.256 + 51.2 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 1.479875 | 5.919498 |
| 4d | 0.512 + 1.024 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.001536 | 0.006144 |
| 4e | 0.512 + 1.024 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.010368 | 0.041472 |
| 4f | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.010281 | 0.041124 |
| 4g | 1.024 + 2.048 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.018432 | 0.073728 |
| 4h | 1.024 + 0.512 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.004608 | 0.018432 |
| 5a | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей api/game.proto | 1.03424 | 4.13696 |
| 5b | 0.256 + 32.768 | ДЗ 1 / верхняя оценка полей api/game.proto | 0.293088 | 1.172352 |
| 5c | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/game.proto | 0.005808 | 0.023232 |
| 5d | 0 + 1.024 | ДЗ 1 / верхняя оценка полей api/game.proto | 4.6592 | 18.6368 |
| 5e | 1.024 + 1.024 | ДЗ 1 / верхняя оценка полей api/game.proto | 0.030761 | 0.123044 |
| 6a | 3.072 + 1.024 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 3.2768 | 13.1072 |
| 6b | 0.256 + 32.768 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.293088 | 1.172352 |
| 6c | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0 | 0 |
| 6d | 3.072 + 1.024 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.061522 | 0.246088 |
| 7a | 2.048 + 4.096 | ДЗ 1 / верхняя оценка полей api/coach.proto | 0.003072 | 0.012288 |
| 7b | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/coach.proto | 0.000019 | 0.000077 |
| 8 | 0.256 + 8.192 | ДЗ 1 / верхняя оценка полей api/game.proto | 0.008448 | 0.033792 |
| 9a | 0.256 + 8.192 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.004224 | 0.016896 |
| 9b | 4.096 + 0.128 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.004224 | 0.016896 |
| 10a | 16.384 + 4.096 | ДЗ 1 / верхняя оценка полей api/inference.openapi.yaml | 0.01024 | 0.04096 |
| 10b | 0.256 + 0.128 | ДЗ 1 / верхняя оценка полей api/inference.openapi.yaml | 0.000019 | 0.000077 |
| 11a | 0.128 + 0.512 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.0172 | 0.0496 |
| 11b | 0.128 + 0.016 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.00243 | 0.00972 |
| 11c | 20.48 + 0.128 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.34776 | 1.39104 |
| 11d | 102.4 + 0.128 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.002051 | 0.002051 |
| 11e | 0.128 + 0.128 | ДЗ 1 / верхняя оценка полей db/postgres.sql | 0.000004 | 0.000004 |
| 12 | 0.512 + 0.064 | ДЗ 1 / верхняя оценка полей api/worker.asyncapi.yaml | 0.00972 | 0.03888 |
| 13 | 0.512 + 0.064 | ДЗ 1 / верхняя оценка полей api/worker.asyncapi.yaml | 0.00972 | 0.03888 |
| 14a | 0.128 + 64 000 | Блок резервирования 64 MB | 32.000064 | 256.000512 |
| 14b | 64 000 + 0.128 | Блок резервирования 64 MB | 0 | 0 |
| 15a | 64 000 + 0.128 | Блок резервирования 64 MB | 32.000064 | 256.000512 |
| 15b | 0.128 + 64 000 | Блок резервирования 64 MB | 1.066669 | 1.066669 |
| 15c | 0.256 + 4.096 | ДЗ 1 / верхняя оценка полей db/object-store.md | 0.000145 | 0.000145 |
| 16a | 0.512 + 2.048 | ДЗ 1 / верхняя оценка полей api/payment-provider.openapi.yaml | 0.00128 | 0.00512 |
| 16b | 0.256 + 1.024 | ДЗ 1 / верхняя оценка полей api/payment-provider.openapi.yaml | 0.00064 | 0.00256 |
| 18a | 0.512 + 2.048 | ДЗ 1 / верхняя оценка полей api/ad-provider.openapi.yaml | 0.0064 | 0.0256 |
| 18b | 0.256 + 1.024 | ДЗ 1 / верхняя оценка полей api/ad-provider.openapi.yaml | 0.0032 | 0.0128 |
| 17 | 1.024 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.000576 | 0.002304 |
| 19 | 1.024 + 0.128 | ДЗ 1 / верхняя оценка полей api/gateway.openapi.yaml | 0.00288 | 0.01152 |
| 20 | 0.256 + 102.4 | ДЗ 1 / верхняя оценка полей api/payment-provider.openapi.yaml | 0.001027 | 0.001027 |
| 21 | 0.256 + 102.4 | ДЗ 1 / верхняя оценка полей api/ad-provider.openapi.yaml | 0.001027 | 0.001027 |
<!-- /generated:traffic -->

### Суммы связей и проверка сходимости

<!-- generated:totals -->
| Связь целиком | Средний RPS/msg/s | Пиковый RPS/msg/s | Средний MB/s | Пиковый MB/s |
| --- | --- | --- | --- | --- |
| 1 | 6 249.516667 | 24 998.066667 | 22.163637 | 88.654546 |
| 2 | 6 252.516667 | 25 010.066667 | 22.167093 | 88.66837 |
| 3 | 770 | 3 080 | 14.43568 | 57.74272 |
| 4 | 1 522.046667 | 6 088.186667 | 3.514802 | 14.059208 |
| 5 | 5 094.02 | 20 376.08 | 6.023097 | 24.092388 |
| 6 | 823.895 | 3 295.58 | 3.63141 | 14.52564 |
| 7 | 0.55 | 2.2 | 0.003091 | 0.012365 |
| 8 | 1 | 4 | 0.008448 | 0.033792 |
| 9 | 1.5 | 6 | 0.008448 | 0.033792 |
| 10 | 0.55 | 2.2 | 0.010259 | 0.041037 |
| 11 | 60.661667 | 212.536667 | 0.369445 | 1.452415 |
| 12 | 16.875 | 67.5 | 0.00972 | 0.03888 |
| 13 | 16.875 | 67.5 | 0.00972 | 0.03888 |
| 14 | 0.5 | 4 | 32.000064 | 256.000512 |
| 15 | 0.55 | 4.05 | 33.066878 | 257.067326 |
| 16 | 1 | 4 | 0.00192 | 0.00768 |
| 17 | 0.5 | 2 | 0.000576 | 0.002304 |
| 18 | 5 | 20 | 0.0096 | 0.0384 |
| 19 | 2.5 | 10 | 0.00288 | 0.01152 |
| 20 | 0.01 | 0.01 | 0.001027 | 0.001027 |
| 21 | 0.01 | 0.01 | 0.001027 | 0.001027 |
<!-- /generated:totals -->

Сумма 2 = сумма 1 +PC+AC: webhook поступает через 17/19, а не web. Для числа входных пользовательских запросов из сумм 1/2 исключаются 1ae/2ae (исходящие доставки) и отдельно показывается heartbeat 1ad/2ad. Game через5a/5e получает `J+T+A+H+0,4D` внешних команд; в6a/6d дополнительно `B+I+TI`, а доставки — `6(A+I)+H+B+TI`. Поэтому простое равенство внешнего HTTP RPS и SQL tx/s было бы ошибкой. Кэш вычитает только 0,9L из 4b. В 4a lookup auth оценён сверху даже для гостей и callbacks; это осознанный запас.

Резервирование не выведено из выдуманного RPS пользователя: 14/15 считают блоки по 64 MB и резерв 32/256 MB/s. Внутри логического postgres — две локальные реплики и одна региональная; при верхнем потоке WAL 32/256 MB/s дополнительный egress primary до `3×32=96` / `3×256=768 MB/s`, отдельно от клиентского SQL. Это верхняя оценка, так как backup stream включает не только WAL. Kafka RF=3 добавляет до двух копий записи: `2×67,5×0,512/1000=0,06912 MB/s` на пике, без протокольного overhead.

### Отдельные профили и ограничения модели

- **Массовый reconnect:** R=500/s, RT=10/s, среднее число столов для capacity считать 4, а не 1,5. 5b/6b: `500×4+10=2010 tx/s`; 5c ещё +25 join/create=2035 установлений/s. Дополнительно после смены владельцев6c до `4100/60=68,333 tx/s`, deadline250 ms. 1i/2i: `(500+10)×132,096/1000=67,36896 MB/s`; отдельно WS upgrade 510/s. За 60 с восстановятся 30 000 PvP соединений. Это верхняя оценка с четырьмя столами на reconnect, хотя средний штатный профиль 1,5.
- **Всплеск 30 с:** удвоить L/K1/U/J/T/A/H/B/I/TI/V/PR/PW/G/X/P/PC/AD/AC/K5/D; R/RT, heartbeat, backup неизменны. E удваивается, если ускорение раздач действительно удваивает hand-close. C остаётся 2/s. Память соединений остаётся на исходные 30 100; RPS и concurrency не смешиваются.
- **LLM отдельно:** C=4/s, Z=0,4/s; вход≤16 384 токенов/s, выход≤1024 токенов/s; при полном времени 30 с до 120 одновременных запросов по закону Литтла на этой верхней границе, но лимит 100 аккаунтов с одной генерацией не позволяет устойчиво держать такой худший режим. Всплеск ограничен 30 с; нужна проверка времени обслуживания/приёмной ёмкости, очередь 16 не гарантирует этот SLO. Отказы внутри профиля учитываются.
- **Повторы callbacks:** множитель d применяется к PC/AC, 17/19, 2af/ag, проверкам 16b/18b и 4h; эмиссия остаётся один раз. d=2 удваивает проверочную нагрузку, а не начисления. Retry amplification для других связей также измеряется отдельно.
- **Redis недоступен:** 4b возрастает с 280 до 2800/s; проверяется отдельно, лимитированный обход сохраняет game priority, снижение доступности не скрывается.

## 6. BUDGET: задержки и повторы

Это проектные пределы участков, не сумма измеренных p99: сумма перцентилей сама по себе не доказывает сквозной p99. Итог проверяется непосредственно на клиенте. Бюджеты включают очередь, сериализацию и дочерние вызовы; вложенную таблицу второй раз к внешнему итогу не прибавляют. Deadline передаётся вниз, дочерний timeout обрезается оставшимся временем. Во всех пользовательских путях n=1; бизнес-повтор с прежним ключом — отдельный запрос. Клиентские таймауты из ДЗ 1 (1/2/3/5/45 с) остаются верхними границами ожидания, а внутренние бюджеты могут закончиться раньше.

### S1, p99 ≤600 ms

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 1d: сеть клиента, request/response ≤20 KiB | Последовательно | n=1, t=600 end-to-end; без retry | 125 на транспорт |
| ingress | Своя работа | — | 25 |
| 2d: gateway | Последовательно | n=1, t=450 | 450 |
| **Итого** | | | **125+25+450=600** |

Внутри 2d (cache miss):

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 4a Q_Auth | Последовательно | 1×30 | 30 |
| 3a GetLobby | Последовательно | 1×20 | 20 |
| 4b Q_Lobby | Последовательно, miss | 1×180 | 180 |
| gateway, очередь/фильтр/serialization | Своя работа | — | 220 |
| **Итого** | | | **450** |

Каталог уроков заменяет 3a/4b чтением локального artifact внутри тех же 450 ms. Auth/register/login отдельно имеют проектный p99 800 ms: сеть/ingress 150 + gateway≤640 =790; gateway: 30 auth +200 tx +≤400 password hashing/очередь +10 envelope =640. Cost hash подбирается измерением, rate limiting обязателен.

### S2, p99 ≤800 ms

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 1f/g сеть + ingress | Последовательно | Один end-to-end запрос | 150 |
| 2f/g gateway | Последовательно | 1×640 | 640 |
| **Итого** | | | **790≤800** |

Внутри 2f/g: `4a 30 + собственная работа gateway 160 +5e 450 =640`. Внутри5e для S2: `game rules/queue 150 +6d 300=450`. Оба вызова n=1, t=450/300. Посадка после ответа создаёт 5c в фоне; наличие replay не теряет первое событие. Pending exit подтверждается по этому бюджету, ожидание конца раздачи в S2 не включается.

### S3a ACK, p99 ≤350 ms; S3b другая доставка, p99 ≤400 ms

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 1h сетевой круг с коротким payload | Последовательно | Один запрос | 110 |
| ingress | Своя работа | — | 10 |
| 2h gateway | Последовательно | 1×230 | 230 |
| **S3a итого** | | | **350** |

Внутри 2h: `4a 30 +gateway routing 50 +5a 150=230`. Внутри 5a: `game queue/rules 50 +6a durable transaction 100=150`. Своя работа включает actor mailbox; очередь не добавляется сверх лимита. После того же commit ACK и персональная рассылка идут параллельно. Общий префикс до commit: upstream клиента55 +ingress10 +gateway80 +game150 =**295 ms**. ACK возвращается за оставшиеся55 ms →**350 ms**. Ветка S3b после того же префикса: `5d20 +2ae20 (fan-out/ingress) +1ae65 (downstream другого клиента)=105 ms`; итого **295+105=400 ms** от исходной отправки. Шесть получателей обслуживаются параллельно, не шесть последовательных RTT. Бюджеты каждого транспортного участка включают его очередь и payload.

### S4 все столы, p99 ≤1500 ms

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| Сеть TCP/TLS, HTTP, WS upgrade, snapshot≤128 KiB | Последовательно | Без скрытых повторов | 520 |
| ingress | Своя работа | — | 20 |
| 2i gateway восстановление | Последовательно | 1×960 | 960 |
| **Итого** | | | **1500** |

520 ms учитывают RTT≤100 ms, два handshake RTT, запрос и upgrade, передачу 128 KiB ≈105 ms при 10 Mbit/s и request overhead. DNS соединения предполагается уже разрешённым из предыдущей сессии; новый DNS lookup измеряется отдельно и расходует оставшийся пользовательский таймаут 5 с. Это уточнение измерительного профиля, не гарантия для произвольной сети.

Внутри 2i: `4a 30 +4e 100 +max(до четырёх 5b по 650) +max(до четырёх 5c по 100) +gateway 80 =960`. 80 ms gateway включают обработку2ac WS upgrade (cap80 ms); его сетевое время входит в520 ms, повторно не складывается. Внутри каждой 5b: `6b 500 +game replay/filter 150=650`. Каждый вызов n=1. Subscribe запускается до HTTP ответа и буферизует события до WS upgrade; он не добавляет второй последовательный поход к БД. Массовое восстановление проверяет те же бюджеты при 2010 tx/s, а не увеличивает их.

### S5, p99 ≤800 ms

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 1: сеть до 50 KiB +ingress | Последовательно | 1 запрос | 160 |
| 2: gateway | Последовательно | 1×640 | 640 |
| **Итого** | | | **800** |

Вложенные варианты внутри 2:

| Вариант | Последовательные/параллельные участки | Итого, ms |
| --- | --- | --- |
| Баланс/история/прогресс | 4a 30 +4c 250 +gateway 360 | 640 |
| Грант/перевод/save/reset | 4a 30 +4f 250 +gateway 360 | 640 |
| Создание покупки/просмотра | 4a 30 +4g 80 +16a или18a 250 +4g 80 +gateway 200 | 640 |
| Callback | Проверка подписи/gateway 210 +4a верхняя оценка30 +16b или18b 250 +4h150 | 640 |

Все n=1, t равен числу участка. Точная граница callback S5 — **поступление callback на ingress →наш ответ провайдеру**; до этого внешняя доставка/действия человека не входят в задержку. 160 ms здесь консервативный резерв на приём/ответ, а пользователь видит зачисление при следующем чтении/обновлении статуса. Backend completion не следует выдавать за время от оплаты до появления фишек на экране.

### S3 наставник: TTFT≤3000, полный ответ≤30000 ms

| Участок | Тип | TTFT timeout / budget, ms | Полный timeout / budget, ms |
| --- | --- | --- | --- |
| Сеть/ingress | Последовательно | 300 | 300 |
| 2w gateway | Последовательно | 1×2700 | 1×29700 |
| **Итого** | | **3000** | **30000** |

Внутри 2w: `4a30 +7a2500 +gateway170=2700` до первого полезного текста; полный ответ `4a30 +7a29300 +gateway370=29700`. Внутри 7a TTFT: `max(8 100,9a100) +9b100 +coach300 +10a2000=2500`. Полный ответ: `max(8 100,9a100)+9b100 +coach initial200 +10a28000 +8 final100 +9b finish100 +coach/output700=29300`. Финальный 8 нужен, чтобы проверить версию перед done. Проверка каждого chunk идёт по уже открытой подписке game, не создаёт RPC на токен.

У 10a отдельные deadlines first useful token 2000 и stream complete 28000; n=1. Из этого не выводится TPOT: p50/95/99 TPOT≤20/50/80 ms измеряется отдельно в inference. Клиент сохраняет таймауты 5000/45000, незавершённый поток считается ошибкой. Для полной сессии при 256 токенах плановый decode p99 budget ≤255×80=20400 ms оставляет резерв внутри 28000 на prefill/очередь, но произведение p99 не доказывает перцентиль полного ответа.

### Фоновые вызовы и служебные пути

| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 3b cache fill после ответа | Последовательно | 1×30 | 30; возраст source_at≤2000 |
| 5c при join после ответа | Последовательно | 1×100 | 100; replay закрывает race |
| Cashout после расчёта | Последовательно | game50 +6a100 +fan-out100, каждый n=1 | 250≤1000 |
| История после hand close | Последовательно | poll≤100 +11a50 +12 publish200 +broker/lag500 +13 delivery100 +11c300 +11b50 +worker100 | 1400≤2000 p99 |
| Cancel | Последовательно | сеть/ingress100 +gateway100 +7b600; внутри7b=coach200 +10b400 | 800; GPU освобождение≤1000 после получения отмены |
| Reconcile | Параллельно 20/21, затем11d | max(1000,1000)+500+worker500 | 2000 на batch; poll100 с — допущение, не latency платежа |
| Backup block 14a→15a | Последовательно | по 2×800 +pause≤100=1700≤2000 на связь | ≤4000; ≤8 chunks одновременно |
| Проверка/restore 15b→14b | Последовательно | те же 2 попытки по800, pause≤100 | ≤4000/chunk, не обещание cold RTO |
| Manifest/retention 15c | Последовательно | 1×1000 на вызов | 1000 |
| SQL retention 11e | После ответа | 1×500 | 500; bounded batch |

Потеря/повтор Kafka выходит за нормальный бюджет свежести: события не выкидываются ради SLO, история помечается delayed. Для максимум 5 с нет ненулевой квоты «допустимых невидимых потерь». Backup очередь не должна накапливать >5 мин WAL: checkpoint age вызывает alert и расходует RPO; timeouts блока не доказывают региональный RPO.

### Реестр timeout каждой операции

Ниже базовые пределы. Для 1* бюджет относится ко всему вложенному запросу плюс транспорт, **не дополнительному сетевому хопу**: transport-only выделения выше. 5a/6a относятся к S3, 5e/6d — к S2 (450/300 ms). Для 2w/7a/10a отдельно действуют TTFT limits 2700/2500/2000 ms. Для stream t — время открытия или доставки очередного события, а не срок жизни соединения; `generate/Explain` — ограниченный полный ответ. Для фоновых SQL транзакций n=1, новые проходы после backoff считаются отдельно и увеличивают lag.

<!-- generated:timeouts -->
| Участок | Тип | Таймаут и повторы | Бюджет, ms |
| --- | --- | --- | --- |
| 1a register | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1b login | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1c logout | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1d listLobby | HTTP sync | n=1, t=600, p=0: 600 ≤ 600 | 600 |
| 1e listLessons | HTTP sync | n=1, t=600, p=0: 600 ≤ 600 | 600 |
| 1f tableCommand | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1g createTraining | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1h act | HTTP sync | n=1, t=350, p=0: 350 ≤ 350 | 350 |
| 1i restore | HTTP sync | n=1, t=1500, p=0: 1500 ≤ 1500 | 1500 |
| 1j getBalance | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1k listLedger | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1l listHistory | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1m getHand | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1n getPurchase | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1o getProgress | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1p saveProgress | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1q resetProgress | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1r claimGrant | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1s transfer | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1t listPackages | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1u createPurchase | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1v createAdView | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1w explain | HTTP sync | n=1, t=30000, p=0: 30000 ≤ 30000 | 30000 |
| 1x cancelExplanation | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1y moderate | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1z drainTable | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1aa listAudit | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1ab ingestTelemetry | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 1ac openEvents | WSS stream | n=1, t=200, p=0: 200 ≤ 200 | 200 |
| 1ad receivePing/sendPong | WSS stream | n=1, t=1000, p=0: 1000 ≤ 1000 | 1000 |
| 1ae sendTableUpdate | WSS stream | n=1, t=65, p=0: 65 ≤ 65 | 65 |
| 2a register | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2b login | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2c logout | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2d listLobby | HTTP sync | n=1, t=450, p=0: 450 ≤ 450 | 450 |
| 2e listLessons | HTTP sync | n=1, t=450, p=0: 450 ≤ 450 | 450 |
| 2f tableCommand | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2g createTraining | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2h act | HTTP sync | n=1, t=230, p=0: 230 ≤ 230 | 230 |
| 2i restore | HTTP sync | n=1, t=960, p=0: 960 ≤ 960 | 960 |
| 2j getBalance | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2k listLedger | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2l listHistory | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2m getHand | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2n getPurchase | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2o getProgress | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2p saveProgress | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2q resetProgress | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2r claimGrant | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2s transfer | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2t listPackages | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2u createPurchase | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2v createAdView | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2w explain | HTTP sync | n=1, t=29700, p=0: 29700 ≤ 29700 | 29700 |
| 2x cancelExplanation | HTTP sync | n=1, t=700, p=0: 700 ≤ 700 | 700 |
| 2y moderate | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2z drainTable | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2aa listAudit | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2ab ingestTelemetry | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2ac openEvents | WSS stream | n=1, t=80, p=0: 80 ≤ 80 | 80 |
| 2ad receivePing/sendPong | WSS stream | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 2ae sendTableUpdate | WSS stream | n=1, t=20, p=0: 20 ≤ 20 | 20 |
| 2af paymentWebhook | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 2ag adWebhook | HTTP sync | n=1, t=640, p=0: 640 ≤ 640 | 640 |
| 3a GetLobby | RESP/TLS sync | n=1, t=20, p=0: 20 ≤ 20 | 20 |
| 3b SetLobby | RESP/TLS sync | n=1, t=30, p=0: 30 ≤ 30 | 30 |
| 4a Q_Auth | SQL sync | n=1, t=30, p=0: 30 ≤ 30 | 30 |
| 4b Q_Lobby | SQL sync | n=1, t=180, p=0: 180 ≤ 180 | 180 |
| 4c Q_Balance/Q_Ledger/Q_History/Q_Hand/Q_Purchase/Q_Progress/Q_Packages/Q_AuditRead | SQL sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 4d Q_Register/Q_Login/Q_Logout | SQL sync | n=1, t=200, p=0: 200 ≤ 200 | 200 |
| 4e Q_Connect | SQL sync | n=1, t=100, p=0: 100 ≤ 100 | 100 |
| 4f Q_Transfer/Q_GrantEligibility/Q_SaveProgress/Q_ResetProgress/Q_Moderate | SQL sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 4g Q_CreateProvider/Q_ProviderURL | SQL sync | n=1, t=80, p=0: 80 ≤ 80 | 80 |
| 4h Q_Receipt | SQL sync | n=1, t=150, p=0: 150 ≤ 150 | 150 |
| 5a Game.Execute | gRPC sync | n=1, t=150, p=0: 150 ≤ 150 | 150 |
| 5b Game.RestoreTable | gRPC sync | n=1, t=650, p=0: 650 ≤ 650 | 650 |
| 5c Game.Subscribe | gRPC stream | n=1, t=100, p=0: 100 ≤ 100 | 100 |
| 5d TableEvent | gRPC stream | n=1, t=20, p=0: 20 ≤ 20 | 20 |
| 5e Game.Execute | gRPC sync | n=1, t=450, p=0: 450 ≤ 450 | 450 |
| 6a Q_UpdateState | SQL sync | n=1, t=100, p=0: 100 ≤ 100 | 100 |
| 6b Q_Restore/Q_Replay | SQL sync | n=1, t=500, p=0: 500 ≤ 500 | 500 |
| 6c Q_TakeOwnership | SQL sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 6d Q_UpdateState | SQL sync | n=1, t=300, p=0: 300 ≤ 300 | 300 |
| 7a Coach.Explain | gRPC stream | n=1, t=29300, p=0: 29300 ≤ 29300 | 29300 |
| 7b Coach.Cancel | gRPC sync | n=1, t=600, p=0: 600 ≤ 600 | 600 |
| 8 Game.GetTrainingView | gRPC sync | n=1, t=100, p=0: 100 ≤ 100 | 100 |
| 9a Q_Context/Q_Progress | SQL sync | n=1, t=100, p=0: 100 ≤ 100 | 100 |
| 9b Q_DialogueStart/Q_DialogueFinish | SQL sync | n=1, t=100, p=0: 100 ≤ 100 | 100 |
| 10a generate | HTTP SSE | n=1, t=28000, p=0: 28000 ≤ 28000 | 28000 |
| 10b cancel | HTTP sync | n=1, t=400, p=0: 400 ≤ 400 | 400 |
| 11a Q_ClaimOutbox | SQL sync | n=1, t=50, p=0: 50 ≤ 50 | 50 |
| 11b Q_AckOutbox | SQL sync | n=1, t=50, p=0: 50 ≤ 50 | 50 |
| 11c Q_Inbox/Q_ClosedHand/Q_ProjectRow | SQL sync | n=1, t=300, p=0: 300 ≤ 300 | 300 |
| 11d Q_Receipt | SQL sync | n=1, t=500, p=0: 500 ≤ 500 | 500 |
| 11e Q_Retention | SQL sync | n=1, t=500, p=0: 500 ≤ 500 | 500 |
| 14a ReadBackup | Replication/TLS sync | n=2, t=800, p≤100: 1700 ≤ 2000 | 2000 |
| 14b RestoreBackup | Replication/TLS sync | n=2, t=800, p≤100: 1700 ≤ 2000 | 2000 |
| 15a PutBackup | S3 HTTPS sync | n=2, t=800, p≤100: 1700 ≤ 2000 | 2000 |
| 15b GetBackup | S3 HTTPS sync | n=2, t=800, p≤100: 1700 ≤ 2000 | 2000 |
| 15c ListBackups/ExpireBackup | S3 HTTPS sync | n=1, t=1000, p=0: 1000 ≤ 1000 | 1000 |
| 16a createCheckout | HTTP sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 16b getStatus | HTTP sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 18a createView | HTTP sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 18b getStatus | HTTP sync | n=1, t=250, p=0: 250 ≤ 250 | 250 |
| 17 paymentWebhook | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 19 adWebhook | HTTP sync | n=1, t=800, p=0: 800 ≤ 800 | 800 |
| 20 listEvents | HTTP sync | n=1, t=1000, p=0: 1000 ≤ 1000 | 1000 |
| 21 listEvents | HTTP sync | n=1, t=1000, p=0: 1000 ≤ 1000 | 1000 |
<!-- /generated:timeouts -->

## 7. SLO и бюджет ошибок

Это покрытие всех НФТ ДЗ 1, а не только доступности HTTP. Измерение L1–L8 — пригодный к использованию результат у клиента; прокси latency не заменяет клиентский SLI. Для callback L6w граница ingress→ACK, внешняя задержка оплаты/доставки callback имеет отдельный диагностический показатель. Для L4 начало — отправка исходного действия; у самостоятельного timer/deal события — время создания серверного события. Нужны синхронизированные часы и контроль погрешности; при ошибке синхронизации измерение отмечается недостоверным, не «успешным».

### SLO задержек (включая p50/p95/p99)

Хорошее событие: корректный результат не дольше соответствующего порога, видимый пользователю. Цели 50%/95%/99%; бюджеты превышений 50%/5%/1%, то есть **500 000 /50 000 /10 000 на миллион** допустимых операций. Каждая операция считается отдельно, приведённые группы задают суммарную ёмкостную оценку, но нельзя компенсировать плохой p99 покупок быстрым getBalance. Окна — каждые 24 ч и отдельный 60-минутный пик. Для 30-секундных всплесков используются отдельные выборки с теми же порогами и явным числом наблюдений; интерполяция малого числа событий не доказательство хвостов.

В следующей таблице абсолютные бюджеты перечислены в порядке p50/p95/p99; дробные результаты округлены вниз. Для таймаута в histogram записывается длительность не меньше timeout; ошибка не исключается из знаменателя. У TPOT в знаменателе только завершённые ответы ≥2 токенов; незавершённые дополнительно нарушают L8/A3, доля отмен показана отдельно. Объём TPOT ниже — верхняя оценка при всех ответах ≥2 токенов.

| ID | НФТ / хорошее событие | p50/p95/p99, ms | N за24 ч | Бюджет24 ч | N пик1 ч | Бюджет пика |
| --- | --- | --- | --- | --- | --- | --- |
| L1 | S1 лобби/уроки | 100/300/600 | 60 588 000 | 30 294 000/3 029 400/605 880 | 10 098 000 | 5 049 000/504 900/100 980 |
| L2 | S2 PvP/обучение | 150/400/800 | 1 296 000 | 648 000/64 800/12 960 | 216 000 | 108 000/10 800/2 160 |
| L3 | S3a PvP/ученик | 80/200/350 | 43 632 000 | 21 816 000/2 181 600/436 320 | 7 272 000 | 3 636 000/363 600/72 720 |
| L4 | S3b все персональные доставки | 100/250/400 | 393 120 000 | 196 560 000/19 656 000/3 931 200 | 65 520 000 | 32 760 000/3 276 000/655 200 |
| L5 | S4 все столы | 300/800/1500 | 583 200 | 291 600/29 160/5 832 | 97 200 | 48 600/4 860/972 |
| L6r | S5 чтения/каталог/прогресс | 150/400/800 | 2 484 000 | 1 242 000/124 200/24 840 | 414 000 | 207 000/20 700/4 140 |
| L6w | S5 гранты/переводы/покупки/callback/прогресс | 150/400/800 | 950 400 | 475 200/47 520/9 504 | 158 400 | 79 200/7 920/1 584 |
| L7 | Наставник TTFT | 500/1500/3000 | 43 200 | 21 600/2 160/432 | 7 200 | 3 600/360/72 |
| L8 | Наставник полный ответ | 6000/15000/30000 | 43 200 | 21 600/2 160/432 | 7 200 | 3 600/360/72 |
| L9 | Наставник TPOT | 20/50/80 | 43 200 | 21 600/2 160/432 | 7 200 | 3 600/360/72 |

L10: возврат фишек после расчёта раздачи, p99≤1000 ms, 99% за24 ч/пиковый час. Предполагаем половину 20 выходов/s отложенными: 10/s пик, 2,5/s среднее. N24=216 000 →≤2160 поздних возвратов; Npeak=36 000 →≤360; на миллион ≤10 000. Для остальных выходов работает L2. Поздний возврат не разрешает нарушение сохранности фишек.

### SLO доступности, скользящие 30 суток

Хорошее событие: корректный результат в пределах timeout ДЗ 1. Бизнес-отказ (занятое место, недостаточно фишек) корректен, техническая ошибка/перегрузка в профиле/плановое обслуживание — нет. Для S3b знаменатель включает **все ожидаемые** доставки, включая потерянные; нельзя считать только полученные ACK. Для LLM карточка вместо генерации и частичный ответ — не успех. Ожидаемые технически отменённые сервисом запросы входят в ошибки; добровольная отмена пользователем выделена отдельно.

| ID | НФТ / группа | SLO30 суток | N30 из нагрузки | Ошибок/миллион | Абсолютный бюджет30 суток |
| --- | --- | --- | --- | --- | --- |
| A1-seat | S2 | 99.95% | 38 880 000 | 500 | 19 440 |
| A1-action | S3a | 99.95% | 1 308 960 000 | 500 | 654 480 |
| A1-delivery | S3b | 99.95% | 11 793 600 000 | 500 | 5 896 800 |
| A1-restore | S4 | 99.95% | 17 496 000 | 500 | 8 748 |
| A1-money | S5 финансовые | 99.95% | 22 032 000 | 500 | 11 016 |
| A2-lobby | S1 лобби/уроки | 99.9% | 1 817 640 000 | 1 000 | 1 817 640 |
| A2-read | S5 чтения | 99.9% | 74 520 000 | 1 000 | 74 520 |
| A2-progress | Сохранение/сброс прогресса | 99.9% | 6 480 000 | 1 000 | 6 480 |
| A3 | Наставник: оба timeout 5/45 с | 99.5% | 1 296 000 | 5 000 | 6 480 |

A1-money **по каждому типу отдельно**: гранты N30=3 240 000, бюджет1620; переводы столько же; создание покупки N30=1 296 000, бюджет648; callback покупки столько же; создание рекламы N30=6 480 000, бюджет3240; callback рекламы столько же. Разделение чтений V и прогресса аналогично коэффициентам LOAD. Для новых auth/admin/telemetry допущение A4=99,9%: N30=(U+D+M)×2 592 000, бюджет floor(0,001N30); таблица нагрузки позволяет пересчитать каждую операцию отдельно. При 0 запросов SLI не определён, бюджет не переносится с соседней операции.

Эквивалент простоя: A1 21,6 мин/30 дней, A2/A4 43,2 мин, A3 216 мин. Он соответствует бюджету запросов **только при равномерном трафике**; фактический бюджет здесь запросный. Региональный час простоя может исчерпать A1 и учитывается, несмотря на отдельный RTO60 мин.

### Согласованность, свежесть, нагрузка и сохранность

| ID | НФТ из ДЗ 1 / хорошее событие или состояние | SLO и окно / границы | Бюджет ошибок |
| --- | --- | --- | --- |
| C1 | Один исход turn, порядок версий, ACK после durable commit; повтор возвращает тот же результат | 100% подтверждённых команд, проверка постоянно и при crash/failover | **0** повторных действий, пропусков подтверждённых версий, ложных ACK |
| C2 | Атомарный wallet↔stack↔pot и переводы между игроками; неотрицательность; сумма равна эмиссии; уникальные receipt и место | 100% операций, включая гонки и unknown COMMIT; учебные стеки не входят в обычную эмиссию | **0** потерянных/дублированных фишек, double seat, отрицательных остатков |
| C3 | Read-your-writes баланса/прогресса, одно управляющее соединение, ≤4 PvP OR 1 training | 100% операций после ACK; stale epoch никогда не commit, независимо от профиля | **0** stale критичных чтений и нарушений лимитов/изоляции |
| C4 | Лобби: source age≤2 с; клиент обновляет раз в5 с →видимая устарелость≤7 с+доставка | 100% выдаваемых как актуальные snapshot внутри профиля; непрерывно | **0** ложных актуальных ответов; отказ/маркер stale учитывается в A2 |
| C5 | История видна за≤2 с p99 после hand close | 99% событий за24 ч/час пика; Eavg16,875/s | 1%=10 000/миллион; N24=1 458 000 →14 580; Npeak243 000 →2430 |
| C6 | История за≤5 с; при превышении виден delayed | 100% событий внутри профиля; 100% задержек>5 с помечены | **0** превышений5 с как целевой максимум; **0** непомеченных задержек, даже при отказе |
| C7 | Наставник соответствует версии своего training-стола; нет чужих карт/PvP помощи; стеки изолированы | 100% выданных chunks/контекстов, включая гонку нового хода; при сомнении отмена | **0** утечек/чужих подсказок/переводов учебных фишек |
| C8 | При разделении нет двух владельцев; затронутые столы/таймеры приостановлены; обрыв одного клиента не останавливает остальных | 100% разделений/обрывов; доступность паузы отдельно расходует A1 | **0** split-brain commit и ненужных остановок других столов |
| D1 | RPO0 при отказе процесса/узла/одной зоны | 100% подтверждённых операций при доступности двух остальных зон | **0** утраченных ACK операций; новая реплика обязана содержать их WAL |
| D2 | RTO≤60 с при том же отказе | 100% случаев; от detection-independent момента отказа до корректной операции восстановленного стола | **0** случаев>60 с; при F отказах бюджет0×F=0; месяц без отказов не доказательство |
| D3 | Потеря региона: recovery point age≤5 мин, единая точка игры/кошелька/прогресса | 100% контрольных точек/региональных отказов | Не более300 с данных на один отказ; **0** точек старше300 с; это временной RPO, не нулевой data-loss |
| D4 | Региональный RTO≤60 мин | 100% случаев, с fencing старого региона и проверкой экономики | **0** случаев>3600 с; cold restore не обещан в этом пределе |
| D5 | После DR незавершённые раздачи отменены, взносы возвращены один раз, покупки/реклама сверены | 100% записей до общей recovery point и подтверждений провайдеров при их доступности | **0** двойных возвратов/начислений; неподтверждённые остаются pending |
| D6 | Ledger/audit≥365d, history≥90d, dialogues30d, backups35d, progress до reset/delete | 100% объектов, пока не истёк соответствующий срок/разрешённое удаление; ежедневная проверка | **0** преждевременных удалений; сроки полного удаления из бэкапов требуют отдельной политики |
| G1 | Собственные данные/инференс/копии в разрешённой географии РФ, без внешнего LLM API | 100% размещений и egress; действующее ограничение проекта/ADR, не новый численный НФТ PDF | **0** нарушений географии и внешних генераций |
| P1 | Заданные пиковые соединения/интенсивности, 60-минутный пик, отдельные 30-секундные всплески и reconnect | Все L/A SLO действуют в этих профилях; вне профиля bounded queues, приоритет игры | **0** ослаблений C/D инвариантов при перегрузке; latency/availability расходуют свои бюджеты |
| P2 | RTTp99≤100ms, loss≤0,1%, down≥10/up≥1 Mbit/s; ограничения размеров | Условие измерения L; фиксируется для каждого испытания/клиентской выборки | Не сервисный error budget; некондиционные сети отдельно, не удаляются из общего отчёта |

D3 не задаёт число «допустимо потерянных операций»: при максимальных 300 с из нагрузки можно оценить риск, но RPO измеряется временем согласованной recovery point, а не процентом запросов. Для D2/D4 выбран строгий смысл исходного «≤», а не незаявленное ослабление до 99% восстановлений. Временной предел и доля превышений указаны раздельно.

## 8. METRICS: точки измерения и источники

Имена `poker_*` ниже — **контракт будущей инструментализации**, а не уже существующие метрики библиотек. `*_duration_seconds` — histogram с bucket на точных порогах SLO, `*_total` — counter. Источник прямо указан; SQL exporter сопоставляет запросы системных представлений PostgreSQL заданным именам. Стандартные exporter/runtime метрики закрепляются после выбора версий. Никаких утверждений о работающем monitoring stack здесь нет.

Метки ограничены: operation из enum, scenario, result_class, mode, dependency, region/zone из фиксированного списка. account_id/table_id/request_id/prompt/cards/email в labels и логи не попадают. Trace id допускается в traces, но не как Prometheus label. Инструментирование не должно передавать закрытые карты/диалоги наружу.

| Контейнер / точка | Что измеряем и зачем | Метрика или проверка | Источник / периодичность | SLO |
| --- | --- | --- | --- | --- |
| web M1 | От отправки до usable result, TTFT/full, включая ошибки/timeouts | `poker_client_operation_duration_seconds`, `poker_client_operations_total{operation,result_class}`, `poker_client_expected_deliveries_total`, `poker_client_received_deliveries_total` | Приложение React, batched RUM через ingestTelemetry; независимый синтетический клиент для проверки потерь телеметрии | L1–L8, L10, A1–A4 |
| web M1 | Задержка истории/лобби видна человеку, reconnect восстанавливает все столы | `poker_client_source_age_seconds`, `poker_client_history_delayed_total`, `poker_client_restore_tables_total` | Приложение; timestamps/версии, clock offset отдельно | C3–C6, L5 |
| web M1 | Измерительный профиль сети, размер сообщения | `poker_client_rtt_seconds`, `poker_client_payload_bytes`; проверка packet loss/bandwidth | RUM RTT и тестовый network harness при каждом нагрузочном опыте; браузер не измеряет достоверно packet loss | P2 |
| ingress M2 | Отказы/очереди/коннекты, чтобы отделить сеть/вход от backend | `poker_edge_requests_total`, `poker_edge_request_duration_seconds`, `poker_edge_connections`, `poker_edge_queue_seconds`, `poker_edge_rejected_total` | Collector логов/статистики HAProxy; имена наших нормализованных рядов | Диагностика L/A; не замена M1 |
| gateway M3 | RED по каждой операции, retries, размер/лимиты | `poker_api_requests_total`, `poker_api_duration_seconds`, `poker_dependency_duration_seconds`, `poker_dependency_attempts_total`, `poker_queue_depth`, `poker_rejected_total` | Rust приложение, middleware + client wrappers | L1–L8, A1–A4, P1 |
| gateway M3 | Сверить ожидаемые и подтверждённые доставки, stale epoch | `poker_delivery_expected_total`, `poker_delivery_acknowledged_total`, `poker_delivery_age_seconds`, `poker_stale_epoch_rejections_total` | Приложение; gap/last_version из heartbeat/restore, без table_id меток | L4, A1-delivery, C3 |
| gateway M3 | Кэш действительно снимает 90% чтений, ответы не устарели | `poker_lobby_cache_requests_total{result_class}`, `poker_lobby_source_age_seconds` | Приложение на GetLobby/SQL snapshot | C4, диагностика L1/LOAD |
| gateway M3 | Финансовые дубли/суммы, действия поддержки | `poker_receipt_duplicate_total`, `poker_emission_chips_total{kind}`, `poker_financial_invariant_violations_total`, `poker_admin_actions_total` | Приложение + сверка ledger; ежедневный audit не заменяется counter | C2, D5–D6 |
| game M4 | Actor mailbox, durable commit, таймер, fan-out | `poker_game_command_duration_seconds`, `poker_game_mailbox_depth`, `poker_game_commits_total`, `poker_game_tick_delay_seconds`, `poker_cashout_after_settlement_seconds` | Rust приложение, monotonic clocks; wall timestamps для correlation | L2–L5, L10, A1, P1 |
| game M4 | Два владельца/дубли turn/утечка карт | `poker_fencing_rejections_total`, `poker_turn_conflicts_total`; проверка allowlist и единственного исхода | Приложение; adversarial/concurrency tests при каждом релизе | C1–C3, C7–C8 |
| coach M5 | Контекст/версия, TTL, лимиты, качество полного ответа | `poker_coach_requests_total{result_class}`, `poker_coach_ttft_seconds`, `poker_coach_complete_seconds`, `poker_coach_stale_chunks_total`, `poker_coach_fallback_total` | Rust приложение; fallback/частичный ответ не success | L7–L8, A3, C7 |
| coach M5 | Приватность и pedagogical correctness | Проверка «нет чужих карт/колоды/PvP в контексте», набор уроков с человеческой оценкой | CI при каждом изменении prompt/модели/проекции; ручная оценка перед release модели | C7; качество обучения дополнительно, численный SLO не выдуман |
| inference M6 | Prefill/decode, TPOT per request, queue/KV/GPU насыщение | `poker_inference_ttft_seconds`, `poker_inference_tpot_seconds`, `poker_inference_queue_seconds`, `poker_inference_active_sequences`, `poker_inference_kv_used_bytes`, `poker_inference_gpu_memory_bytes`, `poker_inference_cancel_release_seconds` | Собственный HTTP adapter + runtime/GPU exporter, отображение native имён после выбора версии | L7–L9, A3, P1; cancel p99≤1 с из training spec |
| worker M7 | Outbox oldest age, проекция, дубли, poison events | `poker_outbox_oldest_age_seconds`, `poker_projection_lag_seconds`, `poker_projected_events_total`, `poker_consumer_duplicates_total`, `poker_consumer_blocked_partitions` | Rust worker + SQL чтение outbox/inbox; end-to-end hand-close→visible | C5–C6, A2-read |
| worker M7 | Сверка провайдеров, резервирование и retention | `poker_reconciliation_last_success_timestamp_seconds`, `poker_backup_recovery_point_age_seconds`, `poker_backup_bytes_total`, `poker_retention_violations_total` | Worker manifest/reconciliation; alert при приближении к300 с, не только после | D3, D5–D6 |
| postgres M8 | Commit/locks/pool, WAL/lag/disk, чтобы найти узкое место ядра | `poker_db_transaction_seconds`, `poker_db_pool_wait_seconds` (клиенты); `poker_pg_replication_replay_lag_seconds`, `poker_pg_wal_bytes_total`, `poker_pg_deadlocks_total`, `poker_pg_database_bytes` | Приложения; SQL exporter из pg_stat_replication, pg_stat_wal.wal_bytes, pg_stat_database.deadlocks, pg_database_size | L2–L6, D1–D4; lag вспомогателен, не доказательство RPO0 |
| postgres M8 | Сохранение ACK и fencing при отказах; экономика после restore | Проверка «ACK set ⊆ committed state на новом primary»; сумма ledger=эмиссия; RTO от injected fault | Изолированное испытание перед release HA и ежемесячно; DR ежеквартально | C1–C3, C8, D1–D5 |
| redis M9 | Память, eviction, hit/miss, latency | `poker_redis_used_memory_bytes`, `poker_redis_evicted_keys_total`, `poker_redis_keyspace_hits_total`, `poker_redis_keyspace_misses_total` | Exporter из Redis INFO used_memory/evicted_keys/keyspace_hits/keyspace_misses; wrapper GetLobby для latency | Диагностика L1/C4; реальный semantic hit — M3 |
| kafka M10 | Lag, ISR, partition skew, bytes | `poker_kafka_consumer_lag_records`, `poker_kafka_under_replicated_partitions`, `poker_kafka_bytes_in_total`, `poker_kafka_publish_seconds` | Consumer position/end-offset API; broker JMX exporter; publisher wrapper | C5–C6; lag в записях дополняется age M7 |
| object-store M11 | Доступность чтения/записи, checksum, возраст usable recovery point | `poker_object_requests_total{result_class}`, `poker_object_request_seconds`, `poker_backup_checksum_errors_total`; восстановление manifest/WAL | S3 client wrapper worker; checksum каждого блока, пробный restore ежемесячно | D3–D6 |
| payment-provider M12 | Наблюдаемые с нашей стороны timeout, статус, callback lag, pending age | `poker_provider_requests_total{dependency,result_class}`, `poker_provider_request_seconds`, `poker_provider_callback_delay_seconds`, `poker_provider_pending_age_seconds` | Gateway/worker client wrappers, timestamp verified receipt; API провайдера после выбора | L6w/A1-money на нашей границе; внешний callback lag диагностический |
| ad-provider M13 | Завершённый просмотр, повторы, timeout/ожидающие награды | Те же `poker_provider_*`, `poker_receipt_duplicate_total{kind=ad}` | Gateway/worker; нельзя заявлять внутреннюю загрузку чужого провайдера | L6w/A1-money, C2, D5 |
| Все M2–M11 | CPU/RSS, queue caps, FDs, restarts; game и inference не вытесняют друг друга | `poker_process_cpu_seconds_total`, `poker_process_resident_memory_bytes`, `poker_process_open_fds`, `poker_process_restarts_total` | Process exporter/оркестратор с нормализацией имён, без предположения о конкретной версии | Диагностика P1/L/A |
| Все хранилища M8–M11 | Сроки и восстановимость, корректность удаления | Проверка retention cutoff/backup dependency chain/progress reset | Ежедневный audit запросов и object manifest, restore ежемесячно | D6 |
| Все M1–M13 | Размещение, egress и внешний API исключён для LLM | Проверка inventory регионов, egress allowlist, DNS/proxy routes, отсутствие внешних LLM credentials | Перед каждым deployment и ежемесячный audit; ограничения провайдеров проверяются до выбора | G1 |
| Все пользовательские пути | Выполнение SLO при пике/всплесках/reconnect/отказе Redis | Воспроизводимый load/fault тест с request rate, throughput, errors, p50/p95/p99 и ресурсами | На согласованном стенде перед performance release; сейчас не выполнялся | P1–P2 и все L/A |

Пороговый SLI считается как `good_count / eligible_count`; histogram bucket выбирается ровно на пороге, не оценивается средним. При наличии RUM sampling показывается coverage, неопределённость и отдельно синтетические измерения; пропавшие клиенты не исчезают из expected delivery denominator. Burn rate для A1/A2/A3 и C5 мониторится на коротком и длинном окнах, конкретная политика paging определяется эксплуатацией. Нулевой counter нарушений инвариантов сам по себе не доказывает корректность — нужны указанные испытания/аудит.

## 9. Проверки и ограничения результата

Команда [scripts/check_hw2.py](../scripts/check_hw2.py) проверяет локальные ссылки, уникальность/покрытие связей, наличие операций в спецификациях, x-scenarios, арифметику LOAD/TRAFFIC, соотношения входов/доставок, нормальные и аварийные множители, соответствие сохранённых таблиц данным. OpenAPI/JSON Schema проверяются валидаторами; gRPC — protoc; SQL DDL и PREPARE — в пустом временном PostgreSQL. Конкретные выполненные команды/версии записаны в [README](../README.md).

Это проверки документа и контрактов. Они не доказывают корректность ещё не написанного покерного движка, качество LLM, производительность, надёжность платежей или HA. Для реализации остаются выбор/фиксация версий, модель/GPU, поставщики, стоимость хранения и проверенный протокол failover. Никаких платных ресурсов, реальных платёжных вызовов или публичного deployment ДЗ 2 не создаёт.

Нормативные источники форматов: [OpenAPI 3.1.1](https://spec.openapis.org/oas/v3.1.1.html), [AsyncAPI 3.0.0](https://www.asyncapi.com/docs/reference/specification/v3.0.0). Для проектного решения о подтверждённом WAL и восстановлении использованы официальные разделы PostgreSQL: [synchronous replication](https://www.postgresql.org/docs/current/warm-standby.html#SYNCHRONOUS-REPLICATION), [continuous archiving/PITR](https://www.postgresql.org/docs/current/continuous-archiving.html). Выбор синхронной реплики не заменяет fencing и тесты orchestrator.
