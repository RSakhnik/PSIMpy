# Python-клиент BIM Bridge

Модули для обращения к BIM Workers Manager из Python и Google Colab.
Python 3.10 или новее.

Версия 0.2.0 сохраняет query API и добавляет отдельный bulk export с durable upload/download, pagination и binary spatial.

## Существующий Colab с токеном (0.2.1)

Ваше подключение сохраняется:

```python
from getpass import getpass
from bim_bridge import BimBridge
bim = BimBridge(token=getpass("Токен BIM Bridge: "), http_timeout=120)
print(bim.health())
```

Для этого пути Manager должен содержать исправление `TokenHttpAdapter` и
`RestApi.Enabled=true`. Оно восстанавливает `/bim-bridge` внутри расширения,
использует прежний `RestApi.Prefix`, Token/TokenEnvironmentVariable и тот же runtime.
При прежнем reverse proxy адрес PSIMpy менять не нужно. В сборке Manager до этого
исправления настройки RestApi игнорировались, что могло приводить к upstream 502.
Token endpoint возвращает metadata с `DownloadProtocol=token-http-chunks-v2`;
PSIMpy продолжает скачивание через result chunks, без HTTP Range.
Прямое подключение ниже остаётся отдельной возможностью и не требуется для этого блокнота.

## Подключение в Colab через Pilot Custom API

```python
%pip install "pilot-bim-bridge[streaming,pandas,numpy] @ git+https://github.com/RSakhnik/PSIMpy.git"
```

Нужен .NET SDK 9 для первой сборки локального адаптера (или готовый адаптер и runtime 9).
Установите SDK в отдельную папку сеанса Colab:

```python
import os, subprocess, urllib.request
urllib.request.urlretrieve("https://dot.net/v1/dotnet-install.sh", "/content/dotnet-install.sh")
subprocess.run(["bash", "/content/dotnet-install.sh", "--channel", "9.0",
                "--install-dir", "/content/dotnet", "--no-path"], check=True)
os.environ["DOTNET_ROOT"] = "/content/dotnet"
os.environ["PATH"] = "/content/dotnet:" + os.environ["PATH"]

from getpass import getpass
from bim_bridge import BimBridge, Condition, Element, FileReference
bim = BimBridge.from_pilot(
    "https://pilot.example/database",  # адрес и база вашего Pilot
    login=input("Логин Pilot: "), password=getpass("Пароль Pilot: "),
)
print(bim.health())
```

Адаптер — локальный дочерний процесс со stdin/stdout. Сеть обслуживает официальный
`HttpPilotClient`, вызывающий Custom API Manager. Прямой транспорт не использует token endpoint `/bim-bridge`. Пароль передаётся через stdin, не через аргументы процесса.
Сборка требует доступа к NuGet. Реальный Linux/Colab login требует проверки на вашем
Pilot; локальные тесты проверяют протокол на fake SDK, без подключения к Pilot.
Подробнее: [транспорт](TRANSPORT.md), [пример Colab](examples/colab_bulk.py).

## Массовая выгрузка

```python
artifact = bim.export_elements(model_id, "outputs/elements.ndjson.gz",
    part_ids=part_ids, property_names=["Name", "GlobalId", "Mass"])
for frame in artifact.iter_dataframes(chunk_size=10000):
    display(frame.head())

spatial = bim.export_spatial(model_id, "outputs/spatial.bbsp", part_ids=part_ids,
    include_meshes=True, include_indices=True).spatial()
spatial.validate()
```

Повторите тот же export с тем же путём после сбоя: checkpoint сохраняет request/task ID,
а download продолжает durable prefix через `GetResultMetadataAsync` / `ReadResultChunkAsync`.
Публикация файла происходит после проверки длины и SHA-256. Изменённый artifact нельзя
продолжить молча. Для перезапуска Colab сохраняйте outputs и checkpoint на постоянном диске.
Один процесс должен владеть каждым destination. Серверные результаты ограничены TTL;
проверенный локальный файл можно повторно открыть без доступного worker.
Итераторы проверяют summary при полном чтении; раннее завершение не подтверждает полный export.
[Binary spatial](BINARY_SPATIAL.md) хранит geometry buffers вне JSON и поддерживает memmap.

`bim.search_page(...)` и `iter_search_elements(...)` используют opaque cursor при
наличии `paged-search-v2`. Cursor привязан к worker, query, snapshot и сроку хранения.
Малые запросы `search_elements`, `read_properties`, `get_spatial_data` сохранены.
Bulk требует новых worker и Manager; отсутствие capability возвращает явную ошибку.

## Совместимость с внешним HTTP adapter

`BimBridge(url, token=...)` работает с opt-in TokenHttpAdapter Manager или прежним внешним adapter.
HTTP endpoint и native Custom API — разные bindings одного runtime. Для нового
chunk path HTTP Range не нужен; legacy HTTP Range helper сохранён для внешних adapter.

## Каталог моделей и частей

```python
from bim_bridge import select_parts

catalog = bim.model_context()
print(catalog["CatalogState"])
parts = select_parts(
    catalog,
    project="УПС - Установка производства серы",
    name_contains="-Piping",
)
for part in parts:
    print(part["DisplayName"], part["ModelKey"], part["ModelPartId"])
```

Название проекта сравнивается целиком без учёта регистра. Используйте название
из `catalog["Models"]`. `select_parts` по умолчанию отклоняет неполный каталог.
`allow_partial=True` разрешает выбрать только уже обнаруженные части. Это не
подтверждает полноту всей модели. Состояния `IsLoaded=false` и `on-demand` сами
по себе не означают отсутствие частей.

## Поиск, свойства и связи

```python
model_id = "d8ea8564-2e67-4f5f-98bc-a0f3f5ed54b8"
part_id = "8608d44f-b986-44a7-89a8-d1fd92dd2a65"

found = bim.search_elements(
    model_id,
    [Condition("Name", "Defined")],
    part_ids=[part_id],
    max_results=10,
)
print("Найдено:", found["Count"], "Усечено:", found["Truncated"])
elements = found["Elements"]
if elements:
    properties = bim.load_properties(model_id, elements)
    relations = bim.get_relations(model_id, elements,
                                 include_parent=True, include_children=True)
    print(properties)
    print(relations)
```

GUID здесь служат примером из УПС. Их доступность зависит от зарегистрированного
воркера. Можно передать GUID части вместо `model_id` без `part_ids`. Для нескольких
частей передавайте GUID общей модели и `part_ids`. Части разных моделей нельзя
объединять в одном запросе. Неизвестный GUID разрешает сам worker.

Ручная ссылка на элемент: `Element(part_id, element_id)`. Методы также принимают
словари `{"ModelPartId": "...", "ElementId": "..."}` из результата поиска.
`property_names=["Name", "GlobalId"]` ограничивает свойства. Без этого параметра
запрашиваются все доступные свойства. Проверяйте `FailedElementIds` и `Warnings`.
У связей проверяйте общий `Truncated` и `ChildrenTruncated` каждого элемента.

Условие имеет параметры `name`, `operator`, `value`, `category`, `data_type`.
Например, `Condition("Name", "Contains", "Pipe", data_type="String")`.
Условия соединяются через `logical_operator="And"` или `"Or"`.
Операторы SDK: `Equal`, `NotEqual`, `Defined`, `NotDefined`, `Contains`,
`NotContains`, `Wildcard`, `Regexp`, `Greater`, `Less`, `GreaterOrEqual`,
`LessOrEqual`. Поддержка зависит от типа свойства и индекса. Сравнения порядка
для строк не следует использовать как способ постраничного чтения.

## Файлы и Excel

```python
file = FileReference("ea19314c-35f4-4691-89da-d678c237314b")
bim.download_file(file, "SubSystemsStatus.xlsx")
excel = bim.read_excel(file, sheet_names=["TDSheet"],
                      include_formulas=True, include_empty_cells=False)
print(excel)
```

Поддерживаются три ссылки:

```python
# GUID объекта исходного файла.
file = FileReference(source_object_id)
# Документ и GUID физического IFile.
file = FileReference(document_id, file_id=physical_file_id)
# Документ и GUID Pilot-объекта исходного файла.
file = FileReference(document_id, file_id=source_object_id)
```

Дополнительно доступны `file_name` и `snapshot_created_at_utc`. Версия задаётся
временем снимка, например `"2026-08-03T12:00:00Z"`, а не отдельным VersionId.
При нескольких подходящих файлах нужно уточнить ссылку. Excel-операция работает
с `.xlsx`. Она возвращает исходную JSON-структуру API с типами ячеек, листами и
формулами. Клиент не подменяет её таблицей Pandas.

Скачивание потоковое, без Base64. Проверяются длина и SHA-256, если сервер передал
их в метаданных. Путь задаёте вы. Имя от сервера не используется как локальный
путь. Существующий файл сохраняется, если не передать `overwrite=True`.

## Задания, ожидание и большие результаты

```python
task = bim.submit("get-model-context", {})
print(task.id)                 # Сохраните ID для продолжения ожидания.
print(task.status())
task.wait(timeout=1800)
result = task.result()
metadata = task.metadata()

# Получить большой JSON сразу на диск, без его загрузки целиком в RAM.
task.download("catalog.json", decompress=True)

# После перезапуска блокнота:
task = bim.task(saved_task_id)
task.wait()
result = task.result()

# Запросить отмену при необходимости:
# task.cancel()
```

`submit` принимает любую операцию API. `run(operation, payload, ...)` объединяет
отправку, ожидание и получение JSON. Для бинарного результата используйте
`submit`, затем `wait` и `download`.

Параметры отправки: `target_model_key`, `preferred_worker_instance_id`,
`required_capabilities`, `priority`, `can_retry`, `max_attempts`,
`expires_at_utc`, `client_request_id`, `protocol_version`. Необязательное время
должно содержать часовой пояс. Для `get-model-context` автоматически используется
capability `model-context`. Не задавайте версию протокола без необходимости.

По умолчанию ожидание задания — 1800 секунд, опрос — раз в 2 секунды, HTTP-таймаут
— 60 секунд. Настройки клиента: `task_timeout`, `poll_interval`, `http_timeout`.
Клиентский таймаут не меняет лимит выполнения на сервере. Проверка общего времени
ожидания выполняется между HTTP-запросами. Текущий запрос может завершиться позже.
`task.wait(cancel_on_timeout=True)` отправит отмену по истечении времени. По
умолчанию задание продолжает работать и его можно снова открыть по ID.

`on_status` получает словарь состояния при каждом опросе. У скачивания `progress`
получает `(downloaded_bytes, total_bytes)`.

`Task.result()` ограничен `max_json_bytes` клиента, по умолчанию 128 MiB.
Потоковое `Task.download()` не имеет этого ограничения. При `decompress=True`
gzip распаковывается после проверки длины и хеша исходных переданных байтов.

## Полная выгрузка и продолжение

В API нет обычной пагинации `search-elements`. Один ответ с `Truncated=true` не
является полной выгрузкой. `iter_search_elements` последовательно обходит явно
заданные части. Большие выборки делятся дополнительными условиями по IFC
`GlobalId`. Этот режим рассчитан на индексы, где `GlobalId` соответствует GUID
элемента. Если безопасно разделить результат нельзя, возникает
`IncompleteResult`, а не молчаливый пропуск элементов.

```python
from bim_bridge import Checkpoints, iter_search_elements, iter_properties, write_jsonl

checkpoint = Checkpoints(bim, "checkpoints/ups-run-001")
ids = iter_search_elements(bim, model_id, [part_id], checkpoints=checkpoint)
batches = iter_properties(bim, model_id, ids, batch_size=500,
                          checkpoints=checkpoint)
records = (element for batch in batches for element in batch["Elements"])
write_jsonl(records, "outputs/properties.jsonl")
```

Повторите тот же код с той же папкой checkpoints после прерывания. Готовые ответы
берутся с диска, незавершённое задание ожидается по сохранённому ID. Если сервер
уже удалил задание или результат, этот запрос создаётся заново. Для новой свежей
выгрузки используйте новую папку. Checkpoints не обеспечивает неизменяемый снимок
Pilot между запросами, поэтому не меняйте исходную модель в ходе выгрузки.
В одной папке должен работать только один процесс.

`iter_properties` выдаёт пакеты свойств. `iter_relations` выдаёт пакеты связей и
делит пакет, если достигнут общий лимит детей. В строгом режиме по умолчанию
пропуски, предупреждения и усечения вызывают `IncompleteResult`. Режим
`strict=False` разрешает частичные пакеты свойств и связей, которые нужно
проверять самостоятельно. `iter_search_elements` не скрывает неполноту.

Генератор может успеть выдать часть записей перед ошибкой. `write_jsonl` сначала
пишет временный файл и публикует его только после успешного завершения генератора.
На локальном диске публикация атомарна. На Google Drive без поддержки hard link
используется копирование с запретом перезаписи. Оно не атомарно. При обычном
исключении неполная копия удаляется. При аварийном отключении среды это не
гарантируется. Для важных выгрузок пишите в `/content`, затем переносите готовый
файл в Drive. Checkpoints также занимают место на диске и содержат данные модели.
Обычный `/content` очищается при удалении среды Colab. Для продолжения между
сессиями сохраните checkpoints на постоянном диске.

Для полной выгрузки в один файл используйте `examples/export_properties.py`.
Клиент не снимает лимиты RAM, диска или размера результата worker. Размер пакета
можно уменьшить. `max_queries` ограничивает число поисковых запросов одной
выгрузки, по умолчанию 10000. При достижении лимита выгрузка считается неполной.

## Ошибки

```python
from bim_bridge import BimBridgeError, TaskTimeout, IncompleteResult

try:
    result = bim.model_context()
except TaskTimeout as error:
    print("Продолжить ожидание задания:", error.task_id)
except IncompleteResult as error:
    print("Неполная выгрузка:", error)
except BimBridgeError as error:
    print(error.code, error.status_code, error.retryable)
```

`TaskFailed` содержит ошибку worker. `IncompleteResult.result` содержит проблемный
ответ. HTTP 401 означает отказ в доступе, 404 — отсутствие, 409 — результат ещё
не готов, 410 — результат истёк, 413 — слишком большой запрос или результат.
Сохраняются коды сервера, включая ограничения ресурсов и недоступность модели.
`BimBridgeError.failure_kind` различает `temporary`, `permanent` и `ambiguous`.
Ошибка транспорта без HTTP-ответа на POST неоднозначна: она не доказывает ни
принятие, ни отклонение задания Manager и не указывает на конкретный worker.

Безопасные GET повторяются при временных сетевых ошибках и HTTP 429/502/503/504.
POST после ошибки транспорта без HTTP-ответа повторяется ограниченно с тем же
`ClientRequestId` (`submit_retries=1` по умолчанию). При исчерпании попыток
сохраните `error.client_request_id` и повторите тот же запрос с этим ID.
Дедупликация действует, пока менеджер хранит задание. Checkpoints делает это
автоматически. Не запускайте новую полную выгрузку после каждого таймаута.

## Соответствие API

| REST или операция | Python |
| --- | --- |
| GET /health | `bim.health()` |
| GET /workers | `bim.workers()` |
| POST /tasks | `bim.submit()` |
| GET /tasks/{id} | `task.status()` |
| DELETE /tasks/{id} | `task.cancel()` |
| GET /tasks/{id}/result | `task.result()` |
| GET /tasks/{id}/result/metadata | `task.metadata()` |
| GET /tasks/{id}/result/content | `task.download()` |
| get-model-context / model-context | `bim.model_context()` |
| search-elements | `bim.search_elements()` |
| load-element-properties | `bim.load_properties()` |
| get-element-relations | `bim.get_relations()` |
| get-element-spatial-data | `bim.get_spatial_data()` |
| download-pilot-file | `bim.download_file()` |
| read-excel-content | `bim.read_excel()` |
| echo / delay / generate-test-result / fail-test | `bim.diagnostic(operation, ...)` |

Полные имена `get_model_context`, `load_element_properties`,
`get_element_relations`, `download_pilot_file`, `read_excel_content` доступны как
синонимы коротких методов. Диагностика требует включённой capability `diagnostics`
у worker. `resolve-model-key` — внутренняя capability, а не отдельная операция.
Регистрация worker, heartbeat и загрузка chunks относятся к внутреннему транспорту
Pilot. Это не потребительские REST-маршруты внешнего Python-приложения.

## Локальная установка и тесты

Из папки проекта:

```text
python -m pip install -e .
python -m unittest discover -s tests -v
```

Быстрый и полный прогон с автономным .NET-стендом описаны в [документации по тестированию](docs/testing.md).

Тесты используют локальный HTTP-сервер и поддельный worker. Они не обращаются к
рабочему Pilot и не требуют токенов. Для сборки пакета:

```text
python -m pip wheel . --no-deps --wheel-dir dist
```

## Пространственные данные

```python
from getpass import getpass
from bim_bridge import BimBridge, Element

bim = BimBridge(token=getpass("Токен BIM Bridge: "))
element = Element(part_id, element_id)
result = bim.get_spatial_data(
    model_id, [element],
    include_descendants=True,
    include_meshes=False,
)
print(result["Elements"][0]["BoundsMin"])
```

Синоним — `get_element_spatial_data`. Capability выбирается автоматически.
В прямом запросе допустимо от 1 до 100 исходных элементов. По умолчанию читается
только сам элемент, без потомков и массивов мешей. `model_version_utc` позволяет
запросить определённый снимок. Параметры ожидания и отмены такие же, как у других методов.

Числа остаются в масштабе SDK. Единицы не назначаются. `CoordinateSpace=sdk-placement`
не означает геодезическую привязку. `SceneCoordinatesVerified` сохраняется как вернул worker.
Отсутствующая собственная геометрия (`no-geometry`) — нормальный результат.
У доменного элемента геометрия может быть у потомков: для неё нужен `include_descendants=True`.

### Пакеты и один снимок

```python
from bim_bridge import ExportSnapshot, Checkpoints, iter_spatial_data

snapshot = ExportSnapshot()
checkpoints = Checkpoints(bim, "checkpoints/spatial")
for batch in iter_spatial_data(
    bim, model_id, elements,
    include_descendants=True,
    snapshot=snapshot,
    checkpoints=checkpoints,
):
    for item in batch["Elements"]:
        print(item["Element"], item["BoundsCenter"])
```

`elements` может быть итератором поиска. Версия из его элементов передаётся дальше.
Без неё первый ответ фиксирует снимок. При смене снимка выгрузка останавливается.
По умолчанию пакет содержит 20 исходных элементов без мешей или 5 с мешами.
`batch_size` позволяет выбрать размер от 1 до 100. Результат пакета сохраняет всю
структуру, включая `MeshDefinitions`. Не объединяйте все меши модели в один список.

`strict=True` проверяет исходные идентификаторы, State, FailedElementIds, ElementErrors,
Warnings и Truncated. Частичный ответ вызывает IncompleteResult. При `strict=False`
ответ возвращается для анализа, но не считается полноценным завершённым кэшем.

Только ошибка завершённого задания worker `RESULT_TOO_LARGE` делит пакет пополам.
Для одного слишком большого исходного элемента ошибка передаётся вызывающему коду.
Сетевые ошибки и локальный предел JSON не вызывают повторных SDK-заданий.
По умолчанию новые пространственные функции задают `can_retry=False`, `max_attempts=1`.
Повторы блоков передачи worker от этого не отключаются.

### Меши непосредственно в файлы

Из локальной папки проекта установите необязательные зависимости:

```text
python -m pip install ".[streaming,pandas]"
```

В Colab загрузите wheel 0.1.3 и установите его:

```python
%pip install "./pilot_bim_bridge-0.1.3-py3-none-any.whl[streaming,pandas]"
```

Если bim_bridge уже был импортирован до обновления, перезапустите ядро.
Для файловой выгрузки достаточно extra `streaming`. pandas нужен только для таблиц.
Обычный PSIMpy и методы габаритов не требуют ни ijson, ни pandas, ни NumPy.

```python
from bim_bridge import export_spatial_data

for file in export_spatial_data(
    bim, model_id, elements,
    "outputs/spatial-run-01",
    include_descendants=True,
    include_meshes=True,
):
    print(file["Path"], file["Complete"], file["ModelVersionUtc"])
```

Весь JSON скачивается на диск. Проверяются транспортные SHA-256 и длина, затем JSON
проверяется потоково через ijson. Массивы мешей не собираются в Python-списки.
После проверки публикуются файл и запись в manifest.json. Меш-пакет самодостаточен:
не удаляйте из него MeshDefinitions и не смешивайте определения разных пакетов или снимков.

Один каталог соответствует одному серверу, токену, модели, набору флагов,
размеру пакета и снимку. Для свежего снимка или других параметров выберите новый каталог.
Не редактируйте manifest.json и .checkpoints вручную. Запускайте только одну выгрузку
в каталог. Если прекращаете итерацию досрочно, закройте генератор через `close()`
или используйте `contextlib.closing` для немедленного освобождения блокировки.

Состояние сохраняется автоматически. После прерывания повторите тот же вызов:
он продолжит по TaskId. ClientRequestId записывается до Submit, поэтому ручное
продолжение после потери ответа использует прежнюю идентичность запроса.
Готовые файлы проверяются по локальному хешу и данным снимка перед повторным использованием.
Если готовый файл повреждён, он скачивается заново из того же задания.
Истёкшее на сервере задание не пересоздаётся файловым режимом молча: ошибка передаётся
пользователю. Для новой попытки можно выбрать отдельный каталог.

Checkpoints, если передан в export_spatial_data, используется для хранения TaskId
и ClientRequestId. Файлы и манифест остаются в указанном каталоге выгрузки.
При strict=False неполный файл сохраняется с Complete=False. Он не используется
как готовый кэш при следующем запуске. В нём нельзя молча считать габариты полными.

### Вершины и DataFrame

```python
from bim_bridge import iter_placed_vertices

result = bim.get_spatial_data(model_id, [element], include_meshes=True)
for x, y, z in iter_placed_vertices(result, element):
    pass  # Здесь выполняется ваш расчёт. Масштаб чисел не меняется.
```

Функция применяет ModelPlacement к локальным вершинам каждого экземпляра.
Она работает без NumPy. Normals и индексы остаются в исходном JSON.

```python
from bim_bridge.dataframe import spatial_result_to_dataframe

table = spatial_result_to_dataframe(result)
display(table)
```

Таблица содержит одну строку на исходный элемент. В ней есть идентификаторы, State,
Scope, счётчики и BoundsMinX/Y/Z, BoundsMaxX/Y/Z, BoundsCenterX/Y/Z.
Отсутствующие габариты остаются пустыми, а не нулевыми. Мешей в таблице нет.
Снимок, CoordinateSpace и MatrixConvention доступны в `table.attrs["spatial"]`.

## Parallel spatial exports (0.3.0)

`client.export_spatial_parallel(...)` shards explicit ElementIds, pins one snapshot and overlaps bounded submit/monitor/download with streaming consumption. Durable session resume, profiling with `export.profile()`, JSON/CSV/HTML reports, defaults and validation: [parallel-exports.md](docs/parallel-exports.md). Existing single-task APIs remain unchanged.

Implementation report and synthetic results: [parallel-implementation-report.md](docs/parallel-implementation-report.md), [parallel-scaling.json](docs/parallel-scaling.json).

0.3.1 additionally recovers the empty-partial/initial-journal crash window and atomically publishes owned shard paths on mounted filesystems without hard links. A real Python process crash/restart test verifies READY-file reuse and no duplicate SDK assignments.
# HTTP retry policy

For the REST connection, `BimBridge(..., http_timeout=60, retries=2,
retry_base=1.0, retry_cap=5.0, retry_jitter=0.2)` controls bounded GET
retries. Delays use exponential backoff with jitter and are recorded per
attempt by the transport telemetry hook. `submit_retries=1` bounds retries of
an ambiguous POST transport failure without an HTTP response. Every attempt
uses the same `ClientRequestId` and request body, relying on Manager's
deduplication contract. HTTP error responses are not automatically retried.
The client cannot infer from `TRANSPORT_ERROR` whether Manager accepted a
request; keep `error.client_request_id` if the retry budget is exhausted.

## Resumable relation traversal

```python
from bim_bridge import walk_relations

for relation in walk_relations(client, model_key, start_ids,
                               direction="children", order="bfs",
                               batch_size=100, state_path="/content/drive/MyDrive/walk.json"):
    process(relation)
```

Run the same call with the same inputs and state path to resume. A resumed
traversal may repeat the last yielded relation, so consumers should use the
`(ModelPartId, ElementId)` pair for idempotent output. The state records the
queue, visited IDs, and model version. The worker must report
`ModelVersionUtc` for durable resumption; a version change stops the traversal.
Keep the state on mounted persistent storage in Colab because its temporary
filesystem does not survive removal of the runtime.

## Resumable paged search

```python
from bim_bridge import iter_search_complete

for element in iter_search_complete(client, model_key, part_ids,
                                    page_size=10000,
                                    state_path="/content/drive/MyDrive/search.json"):
    process(element)
```

The state JSON and adjacent `.ids.sqlite` ledger must be kept together.
The worker must support `paged-search-v2` and report `ModelVersionUtc`.
On `CURSOR_EXPIRED`, the search restarts from the beginning with the original
version and suppresses acknowledged `(ModelPartId, ElementId)` pairs. If the
version changes, the iteration stops. A row delivered just before interruption
may be delivered again on resume; make the consumer idempotent. Page and
restart budgets produce `IncompleteResult`, not a successful completion.

## Parallel properties for explicit IDs

```python
from bim_bridge import iter_properties_parallel

for batch in iter_properties_parallel(client, model_key, element_ids,
        "/content/drive/MyDrive/properties", property_names=["Name", "Mass"],
        batch_size=500, concurrency=4):
    process(batch["Elements"])
```

Each batch uses the worker's `export-elements` operation with explicit
`ElementIds`. The Manager selects a suitable worker. Completed artifacts are
reused after rerunning the same call with identical arguments. The client
checks the artifact summary, version and exact composite ID set before yielding
a batch. Invalid batches get separate bounded attempts (`max_batch_retries`),
while transient transport failures resume the same task path with
`max_transport_resumes` and valid batch artifacts are reused. Keep the entire
directory on persistent storage. This path requires
the worker's `export-elements` and Manager's `artifact-upload-v2` capabilities.

## Discover property schemas

```python
from bim_bridge import discover_property_schemas

report = discover_property_schemas(client, model_key, part_ids,
    "/content/drive/MyDrive/schemas.json", max_pages=500, max_loads=200)
print(report["Status"], report["Coverage"], report["History"])
```

The search groups similar names by replacing digit runs with `#`. Pass a
`group_key` callback and stable `group_name` to choose another rule. The saved
report includes property category, name, type and unit. `search_exhausted`,
`page_budget`, `load_budget`, `time_budget` and `sample_stable` are distinct
outcomes. `sample_stable` does not prove full coverage. A full inventory is
reported only when every searched element was loaded and the search completed.
Keep both the report and adjacent search state and SQLite ledger together.

## Durable REST attempt journal

```python
client = BimBridge(url, token=token,
    event_journal_path="/content/drive/MyDrive/psimpy-events.jsonl")
# The direct Pilot connection accepts the same journal option:
# client = BimBridge.from_pilot(server_database, login, password,
#     event_journal_path="/content/drive/MyDrive/psimpy-events.jsonl")
```

Each HTTP attempt is appended as a separate fsynced JSONL event, including
failures that precede success. Events contain session and operation IDs,
request/task IDs when available, timing, HTTP status, error code and retry
delay. Only a fixed set of fields is written; credentials and request bodies
are excluded. A new process may append to the same file with a new session ID.

```python
from bim_bridge import SessionProfile

profile = SessionProfile.from_jsonl("/content/drive/MyDrive/psimpy-events.jsonl")
print(profile.rows())
profile.save_json("/content/drive/MyDrive/psimpy-profile.json")
```

The session profile reports wall time, the union of overlapping network
intervals, summed per-request time, retry delays, error counts and recovery
rates. Worker processing and queue metrics remain unknown in this REST-only
profile; use `ExportProfile` for measured parallel artifact stages.

## Stream property batches to CSV

```python
from bim_bridge import write_properties_csv

write_properties_csv(
    iter_properties_parallel(client, model_key, element_ids,
        "/content/drive/MyDrive/properties", model_version_utc=version),
    "/content/drive/MyDrive/properties.csv")
```

The long-form CSV includes composite IDs, model version, category, property
name, type, unit and value. It also retains an ID row for an element without
properties. A failed batch leaves no completed CSV file.
Model versions are compared at 100 ns precision after UTC normalization. The
version cell retains the value supplied with its batch.

### Долговечный экспорт идентификаторов поиска

```python
from bim_bridge import Condition, export_search

path = export_search(client, model_key, part_ids, conditions=[Condition("Name")],
                     directory="search-export")
print(path)
```

Для возобновления повторите вызов с тем же каталогом и запросом. Функция
требует `paged-search-v2` и публикует `ids.jsonl` после терминальной страницы.
Ключ строки состоит из `ModelPartId` и `ElementId`. Удалённый или повреждённый
JSONL восстанавливается из целого реестра без обращения к серверу. Для другой
модели, частей, условий или снимка используйте новый каталог.

Каталог должен быть выделенным и находиться на локальной файловой системе
с блокировками и атомарной заменой файлов. Для переноса достаточно скопировать
готовый JSONL. Для возобновления сохраняйте весь каталог. Композиция
`iter_search_complete(..., state_path=...) + write_jsonl(...)` не связывает
подтверждение поиска с публикацией файла. При низкоуровневой обработке
потребитель фиксирует данные до продвижения итератора и допускает повтор.

See [recovery boundaries](docs/reliable-operations.md) for required server
capabilities, durable storage guidance and known limitations.
