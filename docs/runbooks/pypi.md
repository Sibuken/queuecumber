# Publishing the Python SDK to PyPI

The [Python package workflow](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) builds an sdist and a universal wheel with CPython 3.14. Pushes to master, pull requests and manual runs without a version retain the python-package artifact for 14 days. A manual run on master with a version also uploads to PyPI and creates a tag and GitHub Release with the same files.

## Owner setup

1. Create the [GitHub environment](https://github.com/Sibuken/queuecumber/settings/environments) named pypi. Restrict publication to master, require reviewer approval and limit release tag creation to trusted contributors.
2. For a new project register a pending GitHub publisher in [PyPI account publishing](https://pypi.org/manage/account/publishing/). For an existing project use its Publishing settings.

| Field | Value |
|---|---|
| PyPI project | queuecumber |
| Owner | Sibuken |
| Repository | queuecumber |
| Workflow | pypi.yml |
| Environment | pypi |

Registration does not reserve a name. PyPI creates the project on first successful upload. The publishing job has only `id-token: write`. It downloads the current run's checked files and uses `uv publish --trusted-publishing always` with OIDC. It needs neither a checkout nor a PyPI API token. See [uv](https://docs.astral.sh/uv/guides/package/#publishing-your-package), [PyPI](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/) and [PyPA](https://packaging.python.org/en/latest/guides/publishing-package-distribution-releases-using-github-actions-ci-cd-workflows/).

## Preflight

Update pyproject.toml, python/README.md, crates/queuecumber/Cargo.toml and examples/pyproject.toml, then run `make locks` and `cargo build`. Add upgrade notes in `docs/releases/<version>.md` to supply release notes. If the file is absent, GitHub generates the notes. The tag is the exact version prefixed with v. Use a fresh output directory for each build. This example uses 0.3.0.

```sh
make lint check-locks test-supply
.venv/bin/python tools/check_package.py --release-tag v0.3.0 --dist-dir reports/sdk-0.3.0
uvx --from twine~=7.0.0 twine check --strict reports/sdk-0.3.0/*
```

Push the checked commit to master and wait for Python package, recovery and Supply checks. Inspect the artifact and checksums in the build summary. The build creates the wheel from the sdist, checks version, license and schema files, then verifies installation and imports in a clean environment.

## Release

1. Select **Run workflow** on master in [Python package](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml).
2. Enter the version without the v prefix. Leave it empty for verification only. Let the workflow create both the tag and release.
3. The build checks version, tag availability and recovery and supply results for the selected SHA. Verify the SHA and hashes from this run before approving the pypi job.
4. After upload, a separate job with `contents: write` creates the tag at the same commit and attaches both files and release notes. If only that step failed, check tag and release state and choose **Re-run failed jobs**.

Verify the [package page](https://pypi.org/project/queuecumber/) and a clean Python 3.14 installation. Test `from queuecumber import App, Client` in the base environment. Install `queuecumber[postgres]` for the same version and test `from queuecumber.outbox import Outbox, OutboxStart`. The worker binary ships separately.

After an interrupted upload check which files reached PyPI. For OIDC failures compare owner, repository, workflow filename and environment with publisher settings. Correct a published build with a new version and release.
