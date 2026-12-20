# Queuecumber documentation

[English](site/en/index.md) · [Русский](site/ru/index.md)

Both editions are built together by Diplodoc. Keep matching paths in site/en and site/ru. Add pages to each toc.yaml. Design records in adr and internal operating procedures in runbooks are outside the public build.

From the repository root with Node.js from ui/.nvmrc and npm 11, run

```sh
npm --prefix docs ci --ignore-scripts
make docs
python3 -m http.server 8088 --bind 127.0.0.1 --directory docs/dist
```

Open http://127.0.0.1:8088/ and switch languages. To check the first lesson on a disposable Docker project, run `make test-tutorial`. The client must return the same ID twice.

In GitHub, select **Settings → Pages → Build and deployment → Source → GitHub Actions**. The Documentation workflow builds and validates both editions on pull requests. A push to master builds the site. Select **Run workflow** from master to deploy docs/dist. The project path is /queuecumber/. No credentials or generated output belong in the source folders.

## Редактирование

Русская и английская версии используют одинаковые пути. Добавляйте страницы в оба файла toc.yaml. Для локального просмотра выполните команды выше из корня проекта и откройте http://127.0.0.1:8088/. Команда `make test-tutorial` дважды запускает клиент урока в отдельном проекте Docker и сверяет идентификаторы.

Для публикации в настройках Pages выберите GitHub Actions как источник. При проверке pull request выполняется сборка без публикации. При отправке в master сайт собирается. Для публикации docs/dist запустите workflow вручную из master. Каталоги adr и runbooks остаются за пределами сайта.
