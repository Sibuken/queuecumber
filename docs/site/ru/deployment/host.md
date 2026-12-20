# Воркер на Linux под управлением systemd

Разместите копию репозитория в `/opt/queuecumber`. Установите uv, Python 3.14 и указанную в проекте версию Rust. Собирайте приложение без привилегий администратора. Воркер ищет `python` в PATH.

```bash
cd /opt/queuecumber
uv sync --locked --no-dev --extra postgres
cargo build --release --locked
export PATH="$PWD/.venv/bin:$PWD/target/release:$PATH"
queuecumber --version
python -c "from examples.labels import app"
```

## Зарегистрируйте обработчики

Для [примера с этикеткой](../tutorial/first-workflow.md) экспортируйте `QUEUECUMBER_APP=examples.labels:app` и `QUEUECUMBER_BUILD=001`. В оболочке мигратора задайте также прямое подключение `QUEUECUMBER_LISTEN_DSN`. Выполните `queuecumber db migrate` и [назначьте рабочие роли](production.md). Оставьте учётную запись мигратора за пределами службы.

Создайте системного пользователя `queuecumber` с правами чтения и запуска файлов проекта и виртуального окружения. Сохраните настройки в защищённом файле `/etc/queuecumber/worker.env`. Замените оба адреса рабочими подключениями. В примере PostgreSQL доступен локально.

```ini
QUEUECUMBER_APP=examples.labels:app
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
ExecStart=/opt/queuecumber/target/release/queuecumber worker start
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

Проверка должна вернуть HTTP 200. При сбое изучите `journalctl -u queuecumber`. Проверьте импорт модуля, доступность Python и соединение с базой. Для тестового заказа выполните `python -m examples.labels` из того же каталога с подключением клиента в `QUEUECUMBER_DSN`. Для [плавной остановки](shutdown.md) выполните `systemctl stop queuecumber`.
