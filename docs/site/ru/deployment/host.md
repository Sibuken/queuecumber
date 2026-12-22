# Воркер на Linux под управлением systemd

В wheel для Linux версии 0.4.1 входят CLI, воркер, Python SDK и миграции. Нужен CPython 3.14 на x86-64 или ARM64 с glibc 2.28 или новее. Проверьте систему командами `uname -m` и `getconf GNU_LIBC_VERSION`. Rust и Cargo нужны только для сборки из исходников.

Разместите приложение в `/opt/queuecumber`. Для этого примера скопируйте туда [labels.py](https://github.com/Sibuken/queuecumber/blob/master/examples/labels.py). Примеры поставляются отдельно от wheel. Создайте окружение от имени обычного пользователя.

```bash
cd /opt/queuecumber
python3.14 -m venv .venv
. .venv/bin/activate
```

## Установка из индекса пакетов

Для закрытого контура пропустите эту команду и перейдите к следующему разделу.

```bash
python -m pip install --only-binary=:all: 'queuecumber[postgres]==0.4.1'
```

## Установка в закрытом контуре

Для x86-64 возьмите артефакт `offline-cp314-manylinux_2_28_x86_64` из [сборки Python package](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) для тега нужного опубликованного релиза. Распакуйте ZIP в каталог `wheelhouse/`. GitHub хранит эти артефакты 14 дней. Для ARM64 выберите артефакт с окончанием `aarch64`.

Для релиза с поддержкой Python 3.15 выберите подходящий артефакт `offline-cp315-*` и создайте окружение с помощью `python3.15`. Для версии 0.4.1 нужен Python 3.14.

Также можно подготовить пустой каталог на машине с доступом в интернет, той же версией Python, архитектурой и glibc. Скачайте все wheel, включая зависимости для PostgreSQL.

```bash
python3.14 -m pip download --only-binary=:all: --dest wheelhouse 'queuecumber[postgres]==0.4.1'
(cd wheelhouse && sha256sum *.whl > SHA256SUMS)
```

Перенесите каталог в `/opt/queuecumber/wheelhouse`. На целевой машине проверьте контрольные суммы и установите пакеты локально.

```bash
(cd wheelhouse && sha256sum -c SHA256SUMS)
python -m pip install --no-index --only-binary=:all: --find-links=wheelhouse 'queuecumber[postgres]==0.4.1'
```

## Проверка установки

В активированном окружении проверьте версию и каталог. Ожидается `queuecumber 0.4.1` и запись `orders.pack.v1`. Если pip не находит подходящий wheel, посмотрите имя пакета в ошибке. Во внутреннее зеркало нужно добавить и нативные зависимости, включая `pydantic-core` для целевой платформы. Сохраните флаг `--only-binary=:all:`, чтобы исключить сборку из исходников.

```bash
python -m pip check
queuecumber --version
QUEUECUMBER_APP=labels:app queuecumber catalog export
```

## Зарегистрируйте обработчики

Для [примера с этикеткой](../tutorial/first-workflow.md) экспортируйте `QUEUECUMBER_APP=labels:app` и `QUEUECUMBER_BUILD=001`. В оболочке мигратора задайте также прямое подключение `QUEUECUMBER_LISTEN_DSN`. Выполните `queuecumber db migrate` и [назначьте рабочие роли](production.md). Оставьте учётную запись мигратора за пределами службы.

Создайте системного пользователя `queuecumber` с правами чтения и запуска файлов проекта и виртуального окружения. Сохраните настройки в защищённом файле `/etc/queuecumber/worker.env`. Замените оба адреса рабочими подключениями. В примере PostgreSQL доступен локально.

```ini
QUEUECUMBER_APP=labels:app
QUEUECUMBER_BUILD=001
QUEUECUMBER_DSN=postgresql://worker@127.0.0.1/qc
QUEUECUMBER_LISTEN_DSN=postgresql://worker@127.0.0.1/qc
QUEUECUMBER_POOLS='{"workflow":1,"async_io":2}'
QUEUECUMBER_TERMINATION_MS=50000
```

## Запустите службу

Сохраните файл как `/etc/systemd/system/queuecumber.service`. При `KillMode=mixed` первый сигнал завершения получает супервизор. Дочерние процессы Python смогут закончить текущие попытки.

```ini
[Unit]
Description=Queuecumber worker
After=network-online.target
Wants=network-online.target

[Service]
User=queuecumber
WorkingDirectory=/opt/queuecumber
Environment=PATH=/opt/queuecumber/.venv/bin:/usr/local/bin:/usr/bin:/bin
EnvironmentFile=/etc/queuecumber/worker.env
ExecStart=/opt/queuecumber/.venv/bin/queuecumber worker start
Restart=on-failure
KillMode=mixed
TimeoutStopSec=60s

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now queuecumber
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/readyz
```

Проверка должна вернуть HTTP 200. При сбое изучите `journalctl -u queuecumber`. Проверьте импорт модуля, доступность Python и соединение с базой. Для тестового заказа выполните `python labels.py` из того же каталога с подключением клиента в `QUEUECUMBER_DSN`. Для [плавной остановки](shutdown.md) выполните `systemctl stop queuecumber`.
