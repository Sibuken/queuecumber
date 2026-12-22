# Publishing Queuecumber wheels to PyPI

The [Python package workflow](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) builds one wheel for each combination of Linux (glibc 2.28+, x86-64 and ARM64) or macOS ARM64. Intel Mac wheels are not built. Maturin packages the SDK and the compiled Rust CLI and worker. Linux jobs use Zig to target the declared glibc baseline. The project publishes wheels only. A source build requires a checkout with the Rust toolchain.

Publishing a [GitHub release](https://github.com/Sibuken/queuecumber/releases/new) triggers the workflow. Pushes to branches or tags, pull requests, saved drafts and edits to an existing release do not start a build. GitHub also sends [the published event](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#release) for pre-releases. Only use a matching `vX.Y.Z` tag when the package is ready for PyPI.

Each release build retains three artifacts per platform for 14 days. The job builds one `py3-none` platform wheel and tests that same file on CPython 3.14 and 3.15. Only `python-package-*` reaches PyPI and GitHub Releases. Each of `offline-cp314-*` and `offline-cp315-*` contains the platform wheel, the matching dependencies for the PostgreSQL extra verified against `requirements-runtime.lock`, and SHA256SUMS.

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

Update the versions in `pyproject.toml`, `crates/queuecumber/Cargo.toml`, `examples/pyproject.toml` and the installation guides, then run `make locks` and `cargo build`. Prepare upgrade notes in `docs/releases/<version>.md`.

Run `make lint check-locks test-supply`. Use `make check-package` for an optional local wheel and offline installation check. Push the checked commit to `master` and wait for **recovery** and **Supply checks** to pass for that exact SHA.

## Release

1. Open [Draft a new release](https://github.com/Sibuken/queuecumber/releases/new). Select or create a tag for the checked commit. The tag must match the package version prefixed with `v`, for example `v0.4.1` for version `0.4.1`. Copy the prepared notes into the description or use GitHub's generated notes.
2. Select **Publish release**. The release becomes visible before the wheels are available. The workflow verifies the tag, commit and successful checks on `master`. Each platform job checks the wheel's version, platform, executable bit, license, typing files and offline installation with and without the PostgreSQL extra.
3. Inspect the SHA and checksums in the build summary. Approve the `pypi` deployment if the environment requires review. Once all three builds pass, the publishing job uploads their wheels to PyPI.
4. A separate job with `contents: write` attaches the same wheels to the published release. If only this step fails, choose **Re-run failed jobs** to retry attachment without publishing to PyPI again.

Verify the [package page](https://pypi.org/project/queuecumber/) and clean Python 3.14 and 3.15 installations. Test `from queuecumber import App, Client` in the base environment. Install `queuecumber[postgres]` for the same version and test `from queuecumber.outbox import Outbox, OutboxStart`. Activate the environment and check `queuecumber --version` and the [offline install](../site/en/deployment/host.md).

After an interrupted upload check which files reached PyPI. For OIDC failures compare owner, repository, workflow filename and environment with publisher settings. Correct a published build with a new version and release.
