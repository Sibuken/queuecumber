# Publishing Queuecumber wheels to PyPI

The [Python package workflow](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) builds one wheel for each combination of Linux (glibc 2.28+, x86-64 and ARM64) or macOS ARM64. Intel Mac wheels are not built. Maturin packages the SDK and the compiled Rust CLI and worker. Linux jobs use Zig to target the declared glibc baseline. The project publishes wheels only. A source build requires a checkout with the Rust toolchain.

Each build retains two artifacts per platform for 14 days. `python-package-*` contains only the Queuecumber wheel. `offline-cp314-*` also contains the wheels for the PostgreSQL extra and its dependencies, verified against `requirements-runtime.lock`, and SHA256SUMS. Only the first set can reach PyPI and GitHub Releases. Pull requests, pushes to master and manual runs build and verify artifacts only. Pushing a `v<version>` tag builds the same wheels and then publishes them and creates the GitHub release for that tag.

## Owner setup

1. Create the [GitHub environment](https://github.com/Sibuken/queuecumber/settings/environments) named pypi. Restrict publication to the `v*.*.*` tags under deployment branches and tags, require reviewer approval and limit release tag creation to trusted contributors.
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

Update the versions in pyproject.toml, crates/queuecumber/Cargo.toml, examples/pyproject.toml and the installation guides, then run `make locks` and `cargo build`. Add upgrade notes in `docs/releases/<version>.md` to supply release notes. If the file is absent, GitHub generates the notes. The tag is the exact version prefixed with v. Use a fresh output directory for each build. This example uses 0.4.1.

```sh
make lint check-locks test-supply
.venv/bin/python tools/check_package.py --release-tag v0.4.1 --dist-dir reports/sdk-0.4.1
uvx --from twine~=7.0.0 twine check --strict reports/sdk-0.4.1/*
```

Push the checked commit to master and wait for Python package, recovery and Supply checks. Inspect the artifact and checksums in the build summary. Each job verifies the wheel platform, version, executable bit, license, typing files, minimal install and PostgreSQL extra. Both pip installs run with the index disabled and only the virtual environment on PATH. The CLI must report the SDK version and export the example catalog.

## Release

1. Tag the checked master commit and push the tag: `git tag v0.4.1 && git push origin v0.4.1`. The tag name is the release trigger; there is no manual version input.
2. The tag build requires the tagged commit to be on master with successful recovery and supply results for the exact SHA, and checks the tag against the version in pyproject.toml. Verify the SHA and hashes from this run before approving the pypi job.
3. After upload, a separate job with `contents: write` creates the GitHub release for the existing tag and attaches the wheels and release notes. If only that step failed, check tag and release state and choose **Re-run failed jobs**; a retry uploads the wheels to the existing release instead of failing on a duplicate.

Verify the [package page](https://pypi.org/project/queuecumber/) and a clean Python 3.14 installation. Test `from queuecumber import App, Client` in the base environment. Install `queuecumber[postgres]` for the same version and test `from queuecumber.outbox import Outbox, OutboxStart`. Activate the environment and check `queuecumber --version` and the [offline install](../site/en/deployment/host.md).

After an interrupted upload check which files reached PyPI. For OIDC failures compare owner, repository, workflow filename and environment with publisher settings. Correct a published build with a new version and release.
