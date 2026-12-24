# ДЗ 4. Управление трафиком, доставка и наблюдаемость

[Задание](../DZ4.pdf) · [Критерии](homework/hw-4.md) · [НФТ](1-requirements.md) · [Контракты и бюджеты](2-architecture.md) · [Платформа](3-platform.md)

В сценарии S3a игрок отправляет ход и ждёт подтверждения. Из миллиона допустимых ходов бюджет доступности допускает 500 технических ошибок за 30 суток. Суточный бюджет задержки допускает 10 000 ходов на миллион без корректного ответа за 350 мс. Быстрый отказ расходует оба бюджета.

## 1. Путь запроса и лимиты Istio

В dev и prod NLB передаёт TCP 443 через NodePort 30443 на `istio-ingressgateway` в `istio-ingress`. [Gateway poker-edge](../deploy/poker/templates/route.yaml) выбирает его по `istio=ingressgateway`. В ДЗ 3 TLS заканчивался на HAProxy. Теперь Envoy завершает TLS на входе, чтобы видеть метод, путь, статус и длительность. В каждом кластере нужен свой TLS Secret `poker-edge-tls` в `istio-ingress`. Имена для стенда — `dev.poker.example.invalid` и `poker.example.invalid`. Сертификаты и DNS подставляются при установке.

Далее запрос идёт в `poker-ingress:8443` (HAProxy, лимиты и статика), затем в `poker-gateway:8080`. Для будущего образа HAProxy нужно сохранить метод и путь, выставить Host внутреннего Service, отключить повторы и буферизацию SSE. Из gateway идут gRPC в game:9000 и coach:9001, из coach — в game и HTTP/SSE в inference:8443. Прикладные адреса в настройках процессов указывают на Service в namespace `poker`. На обоих портах 8443 локальный протокол теперь HTTP. Шифрование между подами выполняют прокси. Внутренний адаптер inference сохраняет сервисный токен и работает только с собственной моделью.

[Политика namespace](../deploy/poker/templates/mesh.yaml) задаёт STRICT. Для шести ролей отдельная политика сохраняет STRICT и открывает только порт метрик приложения 9090. В mesh действует auto mTLS, для gateway явно указан ISTIO_MUTUAL. Прокси инъецируются по метке пода. Порт 8090 с проверками готовности и drain в исключения не входит. [Причины изменения](adr/0006-hw4-edge.md) и границы проверки зафиксированы отдельно.

### MAPPING

[HTTP-маршруты](../deploy/poker/templates/route.yaml) и [внутренние вызовы](../deploy/poker/templates/internal.yaml) используют [общие значения](../deploy/poker/values.yaml). В парных строках первым идёт вход через шлюз, вторым — HAProxy → gateway. Внешний timeout ограничивает оставшийся на шлюзе путь сверху. Передачу до шлюза и обратно контролирует клиент. Числа из разных уровней не складываются.

В колонке B и t указаны бюджет и таймаут одной попытки в миллисекундах. Они равны на каждом участке. Далее указаны число попыток n и пауза p в миллисекундах. В каждой строке n = 1, p = 0. Поэтому `retries.attempts = n − 1 = 0`, параметры повтора и стандартная пауза 25 мс не применяются. Клиенты не повторяют вызовы автоматически. После потери ACK новый запрос с прежним ключом имеет отдельный deadline.

| Связь | Операция и идемпотентность | B = t, мс · n · p | VirtualService / маршрут | timeout | retries |
| --- | --- | --- | --- | --- | --- |
| 1a / 2a | `register`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1a`<br>`poker-gateway/op-2a` | 800ms / 640ms | `attempts: 0` |
| 1b / 2b | `login`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1b`<br>`poker-gateway/op-2b` | 800ms / 640ms | `attempts: 0` |
| 1c / 2c | `logout`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1c`<br>`poker-gateway/op-2c` | 800ms / 640ms | `attempts: 0` |
| 1d / 2d | `listLobby`, да, чтение | 600 / 450 · 1 · 0 | `poker-edge/op-1d`<br>`poker-gateway/op-2d` | 600ms / 450ms | `attempts: 0` |
| 1e / 2e | `listLessons`, да, чтение | 600 / 450 · 1 · 0 | `poker-edge/op-1e`<br>`poker-gateway/op-2e` | 600ms / 450ms | `attempts: 0` |
| 1f / 2f | `tableCommand`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1f`<br>`poker-gateway/op-2f` | 800ms / 640ms | `attempts: 0` |
| 1g / 2g | `createTraining`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1g`<br>`poker-gateway/op-2g` | 800ms / 640ms | `attempts: 0` |
| 1h / 2h | `act`, да, ключ | 350 / 230 · 1 · 0 | `poker-edge/op-1h`<br>`poker-gateway/op-2h` | 350ms / 230ms | `attempts: 0` |
| 1i / 2i | `restore`, да, ключ | 1500 / 960 · 1 · 0 | `poker-edge/op-1i`<br>`poker-gateway/op-2i` | 1500ms / 960ms | `attempts: 0` |
| 1j / 2j | `getBalance`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1j`<br>`poker-gateway/op-2j` | 800ms / 640ms | `attempts: 0` |
| 1k / 2k | `listLedger`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1k`<br>`poker-gateway/op-2k` | 800ms / 640ms | `attempts: 0` |
| 1l / 2l | `listHistory`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1l`<br>`poker-gateway/op-2l` | 800ms / 640ms | `attempts: 0` |
| 1m / 2m | `getHand`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1m`<br>`poker-gateway/op-2m` | 800ms / 640ms | `attempts: 0` |
| 1n / 2n | `getPurchase`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1n`<br>`poker-gateway/op-2n` | 800ms / 640ms | `attempts: 0` |
| 1o / 2o | `getProgress`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1o`<br>`poker-gateway/op-2o` | 800ms / 640ms | `attempts: 0` |
| 1p / 2p | `saveProgress`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1p`<br>`poker-gateway/op-2p` | 800ms / 640ms | `attempts: 0` |
| 1q / 2q | `resetProgress`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1q`<br>`poker-gateway/op-2q` | 800ms / 640ms | `attempts: 0` |
| 1r / 2r | `claimGrant`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1r`<br>`poker-gateway/op-2r` | 800ms / 640ms | `attempts: 0` |
| 1s / 2s | `transfer`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1s`<br>`poker-gateway/op-2s` | 800ms / 640ms | `attempts: 0` |
| 1t / 2t | `listPackages`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1t`<br>`poker-gateway/op-2t` | 800ms / 640ms | `attempts: 0` |
| 1u / 2u | `createPurchase`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1u`<br>`poker-gateway/op-2u` | 800ms / 640ms | `attempts: 0` |
| 1v / 2v | `createAdView`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1v`<br>`poker-gateway/op-2v` | 800ms / 640ms | `attempts: 0` |
| 1w / 2w | `explain`, да, request_id | 30000 / 29700 · 1 · 0 | `poker-edge/op-1w`<br>`poker-gateway/op-2w` | 30000ms / 29700ms | `attempts: 0` |
| 1x / 2x | `cancelExplanation`, да, ключ | 800 / 700 · 1 · 0 | `poker-edge/op-1x`<br>`poker-gateway/op-2x` | 800ms / 700ms | `attempts: 0` |
| 1y / 2y | `moderate`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1y`<br>`poker-gateway/op-2y` | 800ms / 640ms | `attempts: 0` |
| 1z / 2z | `drainTable`, да, ключ | 800 / 640 · 1 · 0 | `poker-edge/op-1z`<br>`poker-gateway/op-2z` | 800ms / 640ms | `attempts: 0` |
| 1aa / 2aa | `listAudit`, да, чтение | 800 / 640 · 1 · 0 | `poker-edge/op-1aa`<br>`poker-gateway/op-2aa` | 800ms / 640ms | `attempts: 0` |
| 1ab / 2ab | `ingestTelemetry`, нет, дубль RUM | 800 / 640 · 1 · 0 | `poker-edge/op-1ab`<br>`poker-gateway/op-2ab` | 800ms / 640ms | `attempts: 0` |
| 17 / 2af | `paymentWebhook`, да, event_id | 800 / 640 · 1 · 0 | `poker-edge/op-17`<br>`poker-gateway/op-2af` | 800ms / 640ms | `attempts: 0` |
| 19 / 2ag | `adWebhook`, да, event_id | 800 / 640 · 1 · 0 | `poker-edge/op-19`<br>`poker-gateway/op-2ag` | 800ms / 640ms | `attempts: 0` |
| Шлюз → `poker-ingress:8443` | Остальные GET в dev и prod, например `GET /`. Чтение статики, идемпотентно | 2000 · 1 · 0 | `poker-edge/web` | 2s | `attempts: 0` |
| 5a | `Game.Execute`, да, ключ хода | 150 · 1 · 0 | `poker-game/op-5a` | 150ms | `attempts: 0` |
| 5e | `Game.Execute`, да, ключ команды | 450 · 1 · 0 | `poker-game/op-5e` | 450ms | `attempts: 0` |
| 5b | `Game.RestoreTable`, да, чтение | 650 · 1 · 0 | `poker-game/op-5b` | 650ms | `attempts: 0` |
| 7a | `Coach.Explain`, да, request_id | 29300 · 1 · 0 | `poker-coach/op-7a` | 29300ms | `attempts: 0` |
| 7b | `Coach.Cancel`, да, отмена | 600 · 1 · 0 | `poker-coach/op-7b` | 600ms | `attempts: 0` |
| 8 | `Game.GetTrainingView`, да, чтение версии | 100 · 1 · 0 | `poker-game/op-8` | 100ms | `attempts: 0` |
| 10a | `generate`, да, request_id | 28000 · 1 · 0 | `poker-inference/op-10a` | 28000ms | `attempts: 0` |
| 10b | `cancel`, да, отмена | 400 · 1 · 0 | `poker-inference/op-10b` | 400ms | `attempts: 0` |

**Один метод с двумя бюджетами.** В [Game.Execute](../api/game.proto) тип команды находится внутри protobuf. Используем поле метаданных `x-deadline-ms`. Допущение о формате — gateway сам задаёт остаток времени этого RPC целым числом миллисекунд после ограничения родительским deadline. Значение от внешнего клиента не переносится. При остатке 151–450 мс срабатывает первый маршрут 5e, иначе 5a с пределом 150 мс. Когда у 5e осталось ≤150 мс, он тоже идёт по короткому маршруту. Более короткий фактический deadline сохраняет gRPC-клиент. Лимит 5a равен 150 мс, поскольку внутри 2h тратим ещё 30 мс на авторизацию и 50 мс на маршрутизацию. Выбор владельца стола и проверка epoch остаются за игровым контуром.

**Потоки.** В 2w, 7a, 10a timeout ограничивает весь ответ. Вложенные таймеры первого полезного текста 2700, 2500 и 2000 мс проверяют соответственно ingress, gateway и coach. Первый HTTP-заголовок не подтверждает выдачу токена. Общий timeout опущен только у длительных подписок `poker-edge/op-1ac`, `poker-gateway/op-2ac`, `poker-game/op-5c`. У всех `attempts: 0`. Открытие WS ограничивают клиент и ingress (200 и 80 мс), открытие Subscribe — gateway (100 мс). Таймеры heartbeat 1ad/2ad составляют 1000/800 мс, доставки 5d/2ae/1ae — 20/20/65 мс. Это сообщения существующих потоков. Маршрут не обрывает подписку после первого события.

**За пределами mesh.** [Реестр BUDGET](2-architecture.md#реестр-timeout-каждой-операции) задаёт лимиты будущих клиентов. Для 1* действуют также таймеры браузера, для 17/19 контролируем интервал с приёма callback. Таймауты задаются в клиентах Redis (3) и SQL (4) у gateway и в SQL-клиентах game (6), coach (9) и worker (11). В HTTP-клиентах gateway 16/18 предел 250 мс, у worker 20/21 — 1000 мс. Везде по одной попытке. Только копирование блоков 14a/b и 15a/b у worker допускает вторую попытку при временной ошибке, 2 × 800 + до 100 мс паузы с jitter = максимум 1700 из 2000 мс. Для 15c одна попытка 1000 мс. Kafka 12/13 асинхронна, повторы публикации и дедупликация описаны в ДЗ 2. Внешние БД, брокер, S3 и провайдеры не обслуживаются внутренними VirtualService.

### POOL

[DestinationRule poker-gateway](../deploy/poker/templates/mesh.yaml) применяется к Rust API. Один ingress в prod после потери зоны держит до 15 050 клиентских соединений. Для оценки принимаем один upstream на WS и добавляем запас на короткие запросы. Значения требуют проверки под нагрузкой.

| Поле | Значение | Влияние на запросы при нагрузке или отказе |
| --- | --- | --- |
| `trafficPolicy.loadBalancer.simple` | `LEAST_REQUEST` | Из двух случайных равноценных реплик предпочтительна менее занятая. Длинные запросы остаются на выбранной реплике. |
| `trafficPolicy.connectionPool.tcp.maxConnections` | 20 000 | Лимит соединений к upstream-кластеру на исходящем прокси. При 15 050 WS остаётся 4950 соединений. После исчерпания пула новый запрос ждёт доступного соединения в пределах очереди и deadline либо получает отказ. |
| `trafficPolicy.outlierDetection.consecutive5xxErrors` | 5 | После пяти 5xx подряд от одной реплики Envoy может временно убрать её из выбора. Базовый срок 30 с, интервал проверки 10 с, предел исключения 33%. В dev единственная реплика не имеет замены. |

## 2. Доставка через Argo CD

В каждом кластере платформа уже установлена. Нужны namespace `poker`, шесть Secret `poker-<роль>-config` из ДЗ 3, TLS Secret шлюза и доступ к образам. Адреса кластеров условные. Администратор Argo CD сначала регистрирует кластеры и применяет [четыре AppProject](../deploy/argocd/projects.yaml), затем по три Application для [dev](../deploy/argocd/dev.yaml) и [prod](../deploy/argocd/prod.yaml).

- `poker-dev` и `poker-prod` рендерят один [чарт](../deploy/poker/) с releaseName `poker` и файлами `values-dev.yaml` и `values-prod.yaml`. Проекты разрешают только свой кластер и namespace poker. В prod дополнительно доступны PDB и HPA.
- `poker-edge-*` доставляет только [Telemetry](../deploy/telemetry/gateway.yaml) в istio-ingress. `poker-metrics-*` рекурсивно читает [monitoring](../monitoring/) и доставляет PodMonitor и PrometheusRule в monitoring. Это два отдельных проекта с разными разрешениями. В обоих разрешены только два указанных кластера. Во всех проектах один Git-репозиторий и пустой список разрешённых кластерных ресурсов. Права на Secrets не нужны.
- Источник всех приложений — `main` после слияния изменений. В dev автоматическая синхронизация удаляет исчезнувшие из Git ресурсы и исправляет ручные изменения, чтобы проверять состояние ветки. В prod оператор синхронизирует все три приложения на одном проверенном в dev SHA. Сначала Telemetry и мониторинг, затем релиз. Автоматического удаления и исправления отклонений нет. Перед prune проверяют diff и влияние на активные столы. Для отката выбирают предыдущий согласованный SHA всех трёх приложений.
- HPA управляет только `Deployment/poker-gateway` в prod (6–9 реплик). [Шаблон](../deploy/poker/charts/process/templates/workload.yaml) опускает replicas при наличии max. Для существующего Deployment Argo CD игнорирует только `/spec/replicas` и [сохраняет значение при синхронизации](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/#respect-ignore-differences-configs) через `RespectIgnoreDifferences=true`. При первом создании нижнюю границу обеспечит первый цикл HPA. В dev число реплик задано в Git.

## 3. Сбор метрик

[Два PodMonitor](../monitoring/scrape/pods.yaml) ищут поды напрямую, поэтому worker попадает в сбор без Service. У релиза `monitoring` селекторы podMonitorSelector и ruleSelector требуют `release=monitoring`, оба namespaceSelector равны `{}`. Сами объекты лежат в monitoring. У каждого PodMonitor свой namespaceSelector для целей.

### SCRAPE

| Источник | Вид и имя ресурса сбора | Селектор подов | Порт | Путь | interval |
| --- | --- | --- | --- | --- | --- |
| Входной Envoy istio-ingressgateway | PodMonitor `poker-edge` | istio-ingress, `istio=ingressgateway` | http-envoy-prom (15090) | /stats/prometheus | 15s |
| HAProxy ingress, API gateway, game, coach, worker очереди, inference | PodMonitor `poker` | poker, `poker-metrics="true"` | metrics (9090) | /metrics | 15s |
| istio-proxy у каждого из тех же шести процессов | PodMonitor `poker` | poker, `poker-metrics="true"` | http-envoy-prom (15090) | /stats/prometheus | 15s |

Приложения должны отдавать собственные метрики на 9090. Istio добавляет порт 15090 при инъекции прокси, шлюз объявляет его в Deployment. Порт статистики Envoy исключён из перехвата Istio, а у приложения есть точечное исключение в PeerAuthentication. Поэтому Prometheus читает оба источника по HTTP без клиентского сертификата. Порты метрик не опубликованы в Service. Ограничение сетевого доступа к ним внутри кластера нужно проверить на стенде.

[Объединение метрик Istio](https://istio.io/latest/docs/ops/integrations/prometheus/) отключено для приложений. Адрес 15020 не опрашивается, у шлюза отключена аннотация автосбора. Второго ServiceMonitor на эти цели нет. В prod при максимуме HPA получаем 30 подов приложений × 2 + 3 шлюза = 63 цели, в dev 6 × 2 + 1 = 13. Самое короткое окно rate равно 5 мин. При интервале 15 с получаем 20 измерений при штатной работе, в пять раз больше минимума из задания. Один опрос ограничен 5 с.

## 4. Показатели и оповещения

[В ДЗ 2](2-architecture.md#8-metrics-точки-измерения-и-источники) M1 измеряет результат у клиента, M2 — работу HAProxy. По условию ДЗ 4 для обоих показателей берём `istio_requests_total` и `istio_request_duration_milliseconds_bucket` входного Envoy. Только его PodMonitor добавляет `poker_source="edge"`. [Telemetry](../deploy/telemetry/gateway.yaml) ставит на счётчик и гистограмму `scenario="S3a"` для `POST /v1/actions`, прочим запросам присваивает `other`. В метки не попадают URL с идентификатором, тело и ключ хода.

Шлюз измеряет время от приёма запроса до конца ответа. Он не видит потерю до входа, обработку на устройстве или ошибку в теле успешного ответа. Отсчёт ACK в НФТ начинается раньше, у игрока. Поэтому даже при выполнении обеих целей на шлюзе нужна отдельная клиентская проверка.

### SLI

| НФТ из ДЗ 1 | SLO и окно из ДЗ 2 | Бюджет ошибок | Ряд плохих событий и файл правил | Бакет | Алерт | Окна и порог алерта | severity |
| --- | --- | --- | --- | --- | --- | --- | --- |
| S3a, корректное подтверждение хода до таймаута 1 с | A1-action ≥99,95% за 30 суток | 0,05% · 654 480 из 1 308 960 000 | `poker:s3a_availability_bad:ratio30d` в [monitoring/rules/s3a.yaml](../monitoring/rules/s3a.yaml) | — | `PokerS3aAvailabilityBurn` | 1 ч и 5 мин, >14,4× в обоих | page |
| S3a, p99 ACK ≤350 мс | L3 ≥99% за 24 ч и отдельно за час пика | 1% · 436 320 из 43 632 000 за сутки, 72 720 из 7 272 000 за пик | `poker:s3a_latency_bad:ratio24h` и `poker:s3a_latency_bad:ratio1h` в [monitoring/rules/s3a.yaml](../monitoring/rules/s3a.yaml) | ≤350 мс | `PokerS3aLatencyBurn` | 1 ч и 5 мин, >6× в обоих | page |

**Знаменатель.** Для каждой реплики сначала берём rate за всё окно, потом суммируем. Так сброс счётчика одной реплики не портит счётчики остальных. Исключаем невалидные запросы 400, 401, 403, 404 и 410 согласно [контракту act](../api/gateway.openapi.yaml). Считаем 200 и бизнес-конфликт 409 корректными. Шлюз не отличает превышение личной квоты от отказа в пределах профиля, поэтому консервативно включаем все 429 в ошибки наряду с 5xx и обрывами. Числа событий в таблице расчётные. При другой нагрузке допустимое число равно целой части произведения фактического объёма на долю бюджета.

**Числитель.** Правила возвращают `1 − хорошие / допустимые`. Для доступности хороши корректные ответы, общий лимит маршрута `op-1h` для операции `act` равен 350 мс и строже клиентской секунды. Для задержки из них берём только попавшие в накопительный бакет ≤350 мс. Быстрый 503 расходует оба бюджета. При отсутствии успешных рядов числитель хороших событий равен нулю, при нулевом трафике результат отсутствует. Часовой ряд на момент конца пика даёт отдельный срез L3. Упражнение с 30-секундным всплеском из ДЗ 2 оценивается по событиям нагрузочного теста.

В [dev](../infra/platform/gateway-dev.yaml) и [prod](../infra/platform/gateway-prod.yaml) добавлена граница 350 между 250 и 500 мс через [statsHistogramBuckets](https://istio.io/latest/docs/reference/config/annotations/) на подах шлюза. Правило принимает обе записи границы, `350` и `350.0`. Для работы нужны обновлённые поды. Показатель за весь период становится репрезентативным только после накопления данных за это окно.

**Расход бюджета.** В каждом окне сравниваем долю плохих событий с произведением бюджета на множитель. При равномерном трафике расход 2% месячного бюджета за час даёт 0,02 × 30 × 24 = 14,4, порог ошибки 14,4 × 0,05% = 0,72%. Для суточного L3 выбрано 25% бюджета за час, 0,25 × 24 = 6, порог 6%. Это настройки оперативного вызова, цели SLO остаются прежними. Условие `and` требует превышения в обеих выборках. Короткое окно снимает сигнал после восстановления. Если запросов мало, даже один отказ может заметно изменить долю.

Operator выбирает PrometheusRule по метке релиза, генерирует файлы правил и обновляет их через config-reloader. В одной группе через каждую минуту сначала вычисляются шесть рядов, затем два алерта. В обоих окружениях Prometheus отправляет их в уже установленный Alertmanager. Принято имя Service `alertmanager`, namespace `monitoring`, имя порта `web`, API v2. Встроенный Alertmanager чарта выключен. Для реального стенда сверить адрес и маршрутизацию severity=page. Тестовые файлы promtool находятся вне каталога доставки.

### Хранение

В [prod](../infra/platform/monitoring-values-prod.yaml) увеличили retention с 7 до 32 суток. Дополнительные двое суток оставляют запас к 30-дневному окну. Лимит 80GB и PVC 100Gi сохранены. В [dev](../infra/platform/monitoring-values-dev.yaml) оставлены сутки, 8GB и 10Gi. Там проверяем подключение и короткие окна, полный месячный SLI доступен только в prod.

Для оценки в prod допускаем 500 рядов на приложение, 1200 на прокси, 3000 на шлюз и ещё 40 000 на платформу и правила. Получаем `30 × (500 + 1200) + 3 × 3000 + 40 000 = 100 000` рядов. Консервативно считаем все с шагом 15 с. По [формуле Prometheus](https://prometheus.io/docs/prometheus/latest/storage/#operational-aspects) при 2 байтах на точку за 32 суток получаем `100 000 × 32 × 86 400 / 15 × 2 = 36,864 GB`. С допуском 50% на индексы и изменение состава рядов получается 55,296 GB. Даже если считать 80GB десятичными, запаса хватает. При двоичном трактовании лимита до 100 GiB остаётся минимум 20 GiB на WAL, head и уплотнение.

Это оценка без замеров. При той же модели предел 80 GB достигается примерно при 145 тысячах рядов. Если объём растёт быстрее, старые блоки могут удаляться до 30 суток. На стенде сверить скорость поступления сэмплов, размер блоков и возраст старейших данных. При потере зонального тома история не восстановится автоматически.

## 5. Локальная проверка

Из корня репозитория в Linux x86_64 с Bash, curl, tar, sha256sum и доступом к публичным архивам, схемам и Terraform Registry выполнить одну команду.

```bash
bash scripts/check_hw4.sh
```

При проверке использованы Helm 3.17.3, Terraform 1.11.4, kubeconform 0.6.7, promtool 3.4.0, Python 3.13.15 с PyYAML 6.0.4. [Скрипт](../scripts/check_hw4.sh) получает istioctl из архива Istio, проверяет контрольные суммы чартов и кэширует загрузки в `.cache/hw4`. Подключение к Kubernetes и ключи облака не требуются.

1. Для изменённой платформы повторяются fmt, init с `-backend=false -lockfile=readonly` и validate. В lock-файле hashicorp/helm 2.17.0. В обоих tfvars три строковых параметра context, monitoring и environment указывают на свой кластер и файл значений.
2. После dependency build в каждом окружении выполняются lint и template с Kubernetes 1.32.0 для poker, istio-base, istiod, istio-ingressgateway и monitoring. Версии платформы — [Istio 1.25.3](https://github.com/istio/istio/releases/tag/1.25.3) и [kube-prometheus-stack 72.6.2](https://github.com/prometheus-community/helm-charts/releases/tag/kube-prometheus-stack-72.6.2). С `--include-crds` проверяются CRD и [объекты ДЗ 3](../scripts/check_hw3.py), включая Operator, Prometheus, PVC и прежние requests.
3. [Проверка ДЗ 4](../scripts/check_hw4.py) извлекает openAPIV3Schema из CRD этих релизов и [Argo CD v3.0.6](https://github.com/argoproj/argo-cd/tree/v3.0.6/manifests/crds), добавляет стандартные поля Kubernetes и закрывает объекты с перечисленными полями для неизвестных ключей. Для штатных типов используются [строгие схемы Kubernetes 1.32.0](https://github.com/yannh/kubernetes-json-schema/tree/master/v1.32.0-standalone-strict). Kubeconform с `-strict` проверяет рендер poker, Argo CD, Telemetry и monitoring без пропуска схем. Дополнительно istioctl validate проверяет ресурсы Istio. Локальный kube-inject использует шаблон istiod и проверяет наличие порта 15090 у каждого из шести нативных прокси. Скрипт сопоставляет 71 маршрут с моделью и отдельно проверяет маршрут статики. Для всех 72 маршрутов он сверяет имена с MAPPING. Также проверяет границы Execute, селекторы, значения HPA и разрешённые виды ресурсов.
4. Для каждой PrometheusRule извлекается spec. У правил проекта работает `promtool check rules --lint-fatal`. В стандартной группе kube-apiserver-availability из чарта четыре записи с одинаковым именем разделены по кодам 2xx–5xx. Только для этого файла отключена проверка повторяющихся имён. PromQL проверяется, разбиение по code сверяет Python. [Тесты promtool](../scripts/hw4-promtest.yaml) охватывают ошибки и медленные ответы, оба окна, восстановление, отсутствие успехов и нулевой трафик.

20 декабря 2026 года kubeconform принял 34 из 34 объектов в dev и 41 из 41 в prod без пропусков. В каждом окружении проверены 235 правил платформы. Все восемь правил проекта и четыре синтетических сценария прошли проверку.

Образы приложений, сертификаты и адреса кластеров остаются проектными. Не выполнялись apply, установка в кластер, реальные запросы, доставка сообщений дежурному и измерения под нагрузкой.
