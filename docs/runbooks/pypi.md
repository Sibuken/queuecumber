# Выпуск Python SDK в PyPI

[Python package](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) собирает исходный архив и универсальный wheel на CPython 3.14. При push в master, pull request и ручном запуске без версии workflow сохраняет артефакт `python-package` на 14 дней. Для публикации запустите тот же workflow вручную с версией из ветки master. Actions отправит пакет в PyPI и создаст тег и GitHub Release с теми же файлами.

## Первичная настройка владельцем

1. В [настройках окружений GitHub](https://github.com/Sibuken/queuecumber/settings/environments) создайте окружение `pypi`. Разрешите публикацию только из ветки `master`, включите подтверждение выпуска проверяющим и ограничьте создание релизных тегов доверенными участниками.
2. Если проект ещё не создан, откройте [Publishing в аккаунте PyPI](https://pypi.org/manage/account/publishing/) и добавьте ожидающего издателя GitHub. Для уже созданного проекта используйте раздел Publishing в настройках самого проекта.

| Поле | Значение |
|---|---|
| PyPI Project Name | `queuecumber` |
| Owner | `Sibuken` |
| Repository name | `queuecumber` |
| Workflow name | `pypi.yml` |
| Environment name | `pypi` |

PyPI создаст проект при успешной первой загрузке. Регистрация издателя не резервирует имя. У задания публикации есть только разрешение `id-token: write`. Оно скачивает проверенные файлы текущего запуска и выполняет `uv publish --trusted-publishing always` через OIDC. Исходный код в этом задании не извлекается. См. [публикацию с uv](https://docs.astral.sh/uv/guides/package/#publishing-your-package). API-токен PyPI в GitHub не требуется. См. [инструкцию PyPI](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/) и [руководство PyPA](https://packaging.python.org/en/latest/guides/publishing-package-distribution-releases-using-github-actions-ci-cd-workflows/).

## Проверка до релиза

1. Установите новую версию в `pyproject.toml`, проверьте `python/README.md`, обновите lock-файлы командой `make locks`. Имя тега должно в точности совпадать с версией с префиксом `v`.
2. Выполните локальные проверки из корня проекта. Для повторной сборки выберите новый каталог. Пример для версии 0.1.0.

```sh
make lint check-locks test-supply
.venv/bin/python tools/check_package.py --release-tag v0.1.0 --dist-dir reports/sdk-0.1.0
uvx --from twine==7.0.0 twine check --strict reports/sdk-0.1.0/*
```

3. Отправьте проверенный коммит в master. Дождитесь успешных проверок Python package, recovery и Supply checks. Проверьте содержимое артефакта и контрольные суммы в сводке сборки. Скрипт собирает wheel из исходного архива, проверяет версию, лицензию, файлы схем, устанавливает wheel в чистое окружение и проверяет импорты.

## Публикация

1. Откройте [Actions → Python package](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) и выберите **Run workflow**. Укажите ветку `master`.
2. В поле `version` введите версию из `pyproject.toml` без префикса, например `0.1.0`. Пустое поле запускает проверку без публикации. Заранее создавать тег или GitHub Release не нужно.
3. Запустите workflow. Сборка проверит отсутствие тега, результаты recovery и Supply checks для выбранного SHA и совпадение версии. Перед подтверждением задания в окружении `pypi` проверьте SHA и хеши артефактов текущего запуска.
4. После успешной загрузки в PyPI отдельное задание с правом `contents: write` создаст тег `v0.1.0` на том же коммите и GitHub Release с архивами и списком изменений. Если упал только этот шаг, проверьте состояние тега и релиза, затем повторите только неуспешное задание через **Re-run failed jobs**.

После публикации проверьте [страницу пакета](https://pypi.org/project/queuecumber/) и установку в чистом окружении Python 3.14. Убедитесь, что доступны `python -m queuecumber.outbox --help` и импорт `from queuecumber import App, Client`. Бинарник воркера распространяется отдельно.

Если загрузка прервалась, проверьте, какие файлы успели появиться в PyPI. При ошибке OIDC сверьте владельца, репозиторий, имя файла workflow и окружение с настройкой издателя. Для исправления уже опубликованной сборки подготовьте новую версию и отдельный релиз.
