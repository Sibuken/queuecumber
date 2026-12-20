# Queuecumber documentation

[English](site/en/index.md) · [Russian](site/ru/index.md)

Both editions are built together by Diplodoc. Keep matching paths in site/en and site/ru. Add pages to each toc.yaml. Design records in adr and internal operating procedures in runbooks are outside the public build.

From the repository root with Node.js from ui/.nvmrc and npm 11, run

```sh
npm --prefix docs ci --ignore-scripts
make docs
python3 -m http.server 8088 --bind 127.0.0.1 --directory docs/dist
```

Open http://127.0.0.1:8088/ and switch languages. To check the first lesson on a disposable Docker project, run `make test-tutorial`. The client must return the same ID twice.

The examples catalog uses Diplodoc code directives inside file tabs. Add the same directive to both editions under `site/{en,ru}/examples/`, for example `{% code "/examples/hello/basic.py" lang="python" %}`. Use `lang="yaml"` for manifests. The build stages the referenced files from the repository in a temporary input directory. Rebuild after changing an example.

In GitHub, select **Settings → Pages → Build and deployment → Source → GitHub Actions**. The Documentation workflow builds and validates both editions on pull requests. A push to master builds the site. Select **Run workflow** from master to deploy docs/dist. The project path is /queuecumber/. No credentials or generated output belong in the source folders.
