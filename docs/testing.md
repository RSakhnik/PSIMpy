# Тесты PSIMpy

Из корня клона PSIMpy в PowerShell. Нужен Python 3.10 или новее.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e '.[test]'
.\.venv\Scripts\python.exe tools/run_tests.py unit
```

В режиме `unit` межъязыковые тесты пропускаются. Режиму не нужны
.NET SDK и копии Manager или Worker.

## Полный локальный прогон

Установите .NET SDK 9 и Git в PATH. Установите Python-зависимости, как
показано выше, затем запустите:

```powershell
.\.venv\Scripts\python.exe tools/run_tests.py full
```

Этот режим получает закреплённые ревизии с GitHub. Если требуется доступ
к закрытому репозиторию, используйте обычную локальную настройку Git.
Для уже имеющихся копий можно передать их пути:

```powershell
.\.venv\Scripts\python.exe tools/run_tests.py full --manager ../Manager --worker ../AdvancedTools-PSIM_ADMIN-
```

Указанные локальные копии должны быть на SHA из
[файла ревизий](../tools/test-revisions.json). Скрипт переносит в
рабочую область только содержимое закреплённых коммитов. Незакоммиченные
правки в переданных копиях не участвуют в сборке. Оба варианта используют
чистые соседние рабочие копии и отдельные каталоги сборки и временных файлов.
Для первого восстановления .NET-зависимостей может понадобиться доступ к NuGet.

Полный режим проверяет контракты, собирает `Pilot.BimBridge.TestHarness`,
выполняет C#-тест `BinaryWriterDeduplicatesMeshesAndProducesExactHash`,
сверяет SHA-256 и передаёт новые артефакты в Python через
`BIM_BRIDGE_TEST_HARNESS` и `BIM_BRIDGE_INTEROP_ARTIFACT`. Любая ошибка
подготовки или пропуск теста дают ненулевой код. Путь к DLL и артефакту
вычисляется автоматически. Стенд работает с синтетическими данными и
локальным HTTP или stdio. Каждая команда заново готовит артефакты и
удаляет временную рабочую область по завершении.

Межверсионная проверка аварийного восстановления читает исходники
контрольного коммита 216d982e0ad325ec185ebca1a7ef8f5bd578049b через
`git archive`. Поддерево src/bim_bridge этого публичного коммита побайтово совпадает с поддеревом исходного контрольного коммита тестов. Полный режим требует доступности этого объекта Git в
локальной истории PSIMpy. Для него используйте полный клон ветки.

Если неглубокий клон сообщает Missing PSIMpy recovery baseline, получите
объект из origin. Например, из корня
неглубокого клона в PowerShell:

```powershell
git fetch --no-tags --update-shallow origin 216d982e0ad325ec185ebca1a7ef8f5bd578049b
git cat-file -t 216d982e0ad325ec185ebca1a7ef8f5bd578049b
python tools/run_tests.py full
```

Вторая команда должна вывести commit. Полный режим проверяет этот объект до сборки .NET.
