# Пара 12. Сага для асинхронного подсчёта слов

Продолжение ДЗ-10 из ветки `main`. Сервис A (FastAPI) принимает текст, сервис B через 2,5 секунды считает слова методом `str.split()`. Сервисы обмениваются сообщениями через очереди RabbitMQ `tasks` и `results`. В этой версии каждый сервис хранит задачи, исходящие события и историю обработанных сообщений в своей схеме PostgreSQL.

## Сага, outbox, идемпотентность

Выбрана хореография. В операции участвуют два сервиса, каждый реагирует на факт, полученный из очереди. Успешный путь линейный, а единственное бизнес-ветвление возникает, когда клиент отзывает задачу до или после получения результата. Для отзыва достаточно одного события, на которое worker отвечает локальной компенсацией.

| Шаг | Локальная транзакция | Событие-факт | Компенсация при отзыве | Видимое промежуточное состояние |
| --- | --- | --- | --- | --- |
| 1. A принимает текст | Создать задачу и строку outbox | JobAccepted | A переводит задачу в CANCELLED, пишет JobCancelled с причиной client_request | GET возвращает ACCEPTED |
| 2. B готовит результат | Записать число слов, время и строку outbox | ResultPrepared | По JobCancelled B стирает число и время, оставляет запись DISCARDED | В B запись PREPARED, в A ещё ACCEPTED |
| 3. A открывает результат клиенту | Перевести ACCEPTED в DONE, сохранить число и время, записать строку outbox | JobCompleted | A скрывает результат, очищает число и время, фиксирует CANCELLED и JobCancelled в одной транзакции | GET возвращает DONE с результатом |

Одна операция отзыва компенсирует оба изменения в A. Клиент может сразу увидеть CANCELLED, пока B ещё хранит PREPARED. Если отзыв приходит в B раньше самой задачи, B создаёт запись DISCARDED по UUID. Поздний JobAccepted не восстановит результат. Запоздалый ResultPrepared также не вернёт отменённую задачу в DONE.

```mermaid
sequenceDiagram
    participant C as Клиент
    participant A as A / схема api
    participant RA as Релей A
    participant Q as RabbitMQ
    participant RB as Релей B
    participant B as B / схема worker
    C->>A: POST /jobs
    A->>A: TX — ACCEPTED + outbox(JobAccepted)
    A-->>C: 202 после commit
    RA->>Q: JobAccepted → tasks
    Q->>B: JobAccepted
    B->>B: TX — processed + PREPARED + outbox(ResultPrepared)
    RB->>Q: ResultPrepared → results
    Q->>A: ResultPrepared
    A->>A: TX — processed + DONE + outbox(JobCompleted)
    RA->>Q: JobCompleted → tasks
    Q->>B: Учесть доставку JobCompleted
    opt Отзыв клиентом на любом шаге
        C->>A: DELETE /jobs/{id}
        A->>A: TX — CANCELLED + outbox(JobCancelled)
        RA->>Q: JobCancelled → tasks
        Q->>B: JobCancelled
        B->>B: TX — processed + DISCARDED
    end
```

### Где возникала двойная запись

В ДЗ-10 функция `create_job` в `service-a/main.py` помещала задачу в словарь `jobs`, затем вызывала `publish_task`. При потере подтверждения A мог вернуть 503 и удалить задачу, которую брокер уже передал B. Теперь HTTP 202 означает, что A зафиксировал задачу и событие в одной транзакции. При временной недоступности брокера уже запущенный API продолжает принимать задачи, а релей доставляет накопившиеся события после восстановления связи.

В каждой схеме есть таблица `outbox(id UUID PRIMARY KEY, event_type TEXT, payload JSONB, created_at TIMESTAMPTZ, published_at TIMESTAMPTZ)`. Идентификатор события отличается от UUID задачи в payload. Релей берёт неопубликованную строку в порядке создания под блокировку `FOR UPDATE SKIP LOCKED`, отправляет persistent-сообщение в durable-очередь с `mandatory=True` и ждёт publisher confirm. Затем он выставляет `published_at` и фиксирует транзакцию. Сбой после публикации, но до commit оставляет строку доступной для повторной отправки с прежним AMQP message_id.

### Что произойдёт при повторе

- Оба потребителя записывают пару `(consumer, event_id)` в `processed` с первичным ключом и `ON CONFLICT DO NOTHING`. Запись, изменение состояния и следующее исходящее событие входят в одну транзакцию. После commit потребитель отправляет ACK. Повтор с тем же message_id доходит до ACK без повторного эффекта.
- В A результат приходит как ResultPrepared. Для совместимого формата ДЗ-10 A также понимает JobCompleted с полями id, result и completedAt в очереди results. Обновление разрешено только из ACCEPTED. Поэтому даже дубликат с новым message_id не перезапишет время, не восстановит отозванный результат и не породит второй JobCompleted.
- В B финальный JobCompleted из A имеет только id. B учитывает доставку, повторного подсчёта нет. Повтор исходного JobAccepted защищён дополнительно уникальным UUID задачи. Компенсация JobCancelled использует upsert, поэтому при повторе результат остаётся списанным.

## Запуск и проверка

Запустите Docker Desktop и выполните `docker compose up --build -d`. API доступен на http://localhost:8000/docs, RabbitMQ Management на http://localhost:15672 (логин и пароль `jobs`). Состояние PostgreSQL и брокера хранится в именованных томах. Остановить проект можно командой `docker compose down`.

### Windows (PowerShell)

Выполните сценарий целиком. Он выводит тело ответа, HTTP-код и время каждого запроса, автоматически извлекает идентификатор задачи и проверяет результат через три секунды.

```powershell
$response = '{"text":"Queues work without database"}' | curl.exe -sS -X POST http://localhost:8000/jobs -H 'Content-Type: application/json' --data-binary '@-' -w '\n%{http_code}\n%{time_total}\n'
$response
$id = ($response[0] | ConvertFrom-Json).id

curl.exe -sS -w '\nHTTP %{http_code}\n' "http://localhost:8000/jobs/$id"
Start-Sleep -Seconds 3
curl.exe -sS -w '\nHTTP %{http_code}\n' "http://localhost:8000/jobs/$id"
```

### Linux/macOS (Bash)

```bash
response=$(curl -sS -X POST http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"text":"Queues work without database"}' \
  -w '\n%{http_code}\n%{time_total}\n')
printf '%s\n' "$response"
id=$(printf '%s\n' "$response" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
curl -sS -w '\nHTTP %{http_code}\n' "http://localhost:8000/jobs/$id"
sleep 3
curl -sS -w '\nHTTP %{http_code}\n' "http://localhost:8000/jobs/$id"
```

POST вернёт `202` и UUID. Пока B обрабатывает текст, GET вернёт `ACCEPTED`, после обработки — `DONE`, `result.wordCount = 4` и время `completedAt` в UTC. При нагрузке повторите GET позже. Чтобы проверить накопление задач, остановите B командой `docker compose stop worker`, отправьте текст и посмотрите столбец Ready очереди tasks в RabbitMQ Management. Выполните `docker compose start worker` и дождитесь DONE.

Для отзыва выполните `curl.exe -X DELETE "http://localhost:8000/jobs/$id"` в PowerShell. GET вернёт CANCELLED. Чтобы увидеть компенсацию у B, выполните следующую команду после доставки JobCancelled.

```powershell
docker compose exec postgres psql -U jobs -c "SELECT status, word_count, completed_at FROM worker.jobs WHERE id='$id'"
```

Ожидается DISCARDED с пустыми полями числа слов и времени.

### Автоматические тесты

В работающем проекте выполните:

```bash
docker compose exec api python -m unittest -v test_delivery
```

Тесты создают временную схему PostgreSQL и отдельную очередь RabbitMQ. Первый тест прерывает релей исключением после реального publisher confirm. Следующий вызов релея открывает новое соединение с БД и публикует ту же строку ещё раз. Проверяются две доставки с одинаковым message_id, один результат с исходным временем, одна запись processed и один исходящий JobCompleted. Второй тест проверяет повторный отзыв и запоздалый результат. Ожидается `Ran 2 tests` и `OK`.

## Использование LLM

Автор задания предоставил условие и согласовал реализацию уровней 1 и 2 на основе ДЗ-10. Агент изучил предыдущий чат и код, подготовил схему, таблицу компенсаций, изменения сервисов и Compose, тесты и команды проверки. При проверке агент исправил создание временной схемы теста. Ручных правок пользователя в этой реализации не требовалось.

**Первый промпт (сокращённо)**

Создай ветку от `main` для продолжения ДЗ-10. В README опиши сагу минимум из трёх шагов. Для каждого шага укажи событие, видимое состояние и компенсацию. Нарисуй схему и обоснуй выбор хореографии или оркестрации. Найди в ДЗ-10 место двойной записи и покажи, как сохранить состояние и событие в одной транзакции через outbox. Опиши работу релея и поведение сервисов A и B при повторной доставке. На первом уровне реализуй обработчик и проверь тестом, что две доставки одного события дают один результат. На втором добавь transactional outbox и проверь сценарий сбоя: RabbitMQ уже принял сообщение, но релей остановился до записи отметки об отправке. После перезапуска релей отправит то же событие ещё раз, а обработчик сохранит результат только один раз. Бонус — перенеси ДЗ-10 в Kubernetes. Возьми docker-compose.yml из ветки main, выполни kompose convert и добавь итоговые манифесты в homework-12. В README опиши, что перенеслось автоматически и что пришлось поправить вручную: порты Service, пробы готовности и живости, запуск без depends_on и доступ с компьютера. Проверь в локальном кластере, что API, worker и RabbitMQ запущены, POST /jobs возвращает 202, а GET /jobs/{id} после обработки показывает DONE.


## Бонус. ДЗ-10 в Kubernetes

Для конвертации использован `docker-compose.yml` из ветки `main` (ДЗ-10). Kompose 1.39.0 создал основу для [манифеста](kubernetes/hw10.yaml). Исходники API и worker для сборки берутся из той же ветки.

| Что | Что сгенерировал Kompose | Что изменено вручную |
| --- | --- | --- |
| Контейнеры | Три Deployment с одной репликой, переменные окружения, образ RabbitMQ | Для API и worker указаны теги локальных образов и `imagePullPolicy: Never` |
| Service | API на порту 8000 и RabbitMQ Management на 15672. Worker не слушает входящие порты | В Service RabbitMQ добавлен AMQP-порт 5672, по которому к брокеру обращаются оба приложения |
| Пробы | Healthcheck RabbitMQ перенесён в liveness-пробу | RabbitMQ получил readiness-пробу. Обе проверки RabbitMQ выполняются от пользователя `rabbitmq`, чтобы проверка не создавала Erlang cookie от root. API получил HTTP-пробу готовности и TCP-пробу живости |
| Данные RabbitMQ | Отдельный том не сгенерирован | Добавлен `emptyDir` для `/var/lib/rabbitmq`: в Docker Desktop брокер запускался с ошибкой доступа к `.erlang.cookie`. Данные сохраняются при перезапуске контейнера в том же Pod и теряются при удалении Pod |
| `depends_on` | Порядок запуска из Compose не перенесён | Init-контейнеры API и worker ждут доступности `rabbitmq:5672`. После старта приложения используют повторные подключения из ДЗ-10 |
| Доступ с компьютера | Внутренние Service вместо привязок к localhost | API и Management UI открываются локально через `kubectl port-forward` |

### Воспроизведение конвертации и сборка

В PowerShell из корня репозитория подготовьте исходники ДЗ-10 и образы. Для повторной конвертации нужен [Kompose](https://kompose.io/installation/).

```powershell
$hw10 = Join-Path $env:TEMP ("hw10-" + [guid]::NewGuid())
New-Item -ItemType Directory $hw10 | Out-Null
git archive --format=zip -o "$hw10/source.zip" main
Expand-Archive "$hw10/source.zip" "$hw10/source"
kompose -f "$hw10/source/docker-compose.yml" convert --out "$hw10/generated.yaml"

docker build -t hw10-api:local "$hw10/source/service-a"
docker build -t hw10-worker:local "$hw10/source/service-b"
```

Для Docker Desktop с одним узлом kind загрузите образы в containerd. Узел проверенного кластера называется `desktop-control-plane`. Если имя отличается, уточните его через `kubectl --context docker-desktop get nodes`.

```powershell
docker save -o "$hw10/images.tar" hw10-api:local hw10-worker:local
docker cp "$hw10/images.tar" desktop-control-plane:/root/hw10-images.tar
docker exec desktop-control-plane ctr -n k8s.io images import /root/hw10-images.tar
docker exec desktop-control-plane rm /root/hw10-images.tar
```

### Развёртывание и проверка

Примените манифест с ручными правками:

```powershell
kubectl --context docker-desktop create namespace hw10-bonus
kubectl --context docker-desktop -n hw10-bonus apply -f kubernetes/hw10.yaml
kubectl --context docker-desktop -n hw10-bonus wait --for=condition=available deployment --all --timeout=120s
kubectl --context docker-desktop -n hw10-bonus get pods,svc
kubectl --context docker-desktop -n hw10-bonus port-forward service/api 18000:8000
```

Оставьте `port-forward` запущенным. Во втором терминале отправьте задачу и запросите результат.

```powershell
$r = Invoke-WebRequest -Method Post http://127.0.0.1:18000/jobs -ContentType application/json -Body '{"text":"One two three four"}'
$r.StatusCode
$id = ($r.Content | ConvertFrom-Json).id
Start-Sleep -Seconds 4
Invoke-RestMethod "http://127.0.0.1:18000/jobs/$id" | ConvertTo-Json
```

Ожидается HTTP `202`, затем `DONE` и `result.wordCount = 4`. Для очередей `tasks` и `results` откройте отдельный туннель `kubectl --context docker-desktop -n hw10-bonus port-forward service/rabbitmq 15673:15672` и перейдите на http://127.0.0.1:15673 (логин и пароль `jobs`).

Проверено в Docker Desktop с kind (Kubernetes 1.36.1). Все три Pod достигли `Ready`. Через локальный туннель API вернул `202`, затем `DONE` и четыре слова. Через Management API подтверждено наличие очередей `tasks` и `results`. При остановленном worker задача оставалась в `ACCEPTED` и перешла в `DONE` после его запуска.

Для удаления учебного развёртывания остановите туннели и выполните `kubectl --context docker-desktop delete namespace hw10-bonus`.

Kompose, ручные правки манифестов и проверка подготовлены агентом по запросу использовать Compose из `main` и добавить результат в `homework-12`.
