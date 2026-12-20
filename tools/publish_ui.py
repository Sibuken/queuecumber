# SPDX-FileCopyrightText: Queuecumber contributors

"""Install a verified UI artifact while retaining old releases for rollback."""

import argparse
import hashlib
import json
import re
import tempfile
from pathlib import Path


def _stage_files(source: Path, staged: Path, data: dict) -> None:
    for name, digest in data["files"].items():
        if name != "index.html" and not re.fullmatch(
            r"assets/[\w.-]+-[\w-]{8,}\.(css|js)",
            name,
        ):
            msg = "invalid asset"
            raise ValueError(msg)
        path = source / name
        if path.resolve() != source.resolve() / name:
            msg = "asset link"
            raise ValueError(msg)
        content = path.read_bytes()
        if hashlib.sha256(content).hexdigest() != digest:
            msg = "asset integrity"
            raise ValueError(msg)
        (staged / name).write_bytes(content)


def install(source: Path, root: Path, expected: str, *, critical: bool = False) -> None:
    """Verify the artifact before making it active."""
    manifest = (source / "bundle.json").read_bytes()
    if source.is_symlink() or hashlib.sha256(manifest).hexdigest() != expected:
        msg = "untrusted manifest"
        raise ValueError(msg)
    data = json.loads(manifest)
    if not data["apiMin"] <= 1 <= data["apiMax"] or "index.html" not in data["files"]:
        msg = "unsupported bundle"
        raise ValueError(msg)
    root.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        staged = Path(tmp) / "bundle"
        (staged / "assets").mkdir(parents=True)
        _stage_files(source, staged, data)
        (staged / "bundle.json").write_bytes(manifest)
        if not (root / expected).exists():
            staged.rename(root / expected)
        else:
            for file in staged.rglob("*"):
                if (
                    file.is_file()
                    and (root / expected / file.relative_to(staged)).read_bytes()
                    != file.read_bytes()
                ):
                    msg = "modified release"
                    raise ValueError(msg)
        pointer = Path(tmp) / "current"
        pointer.write_text(expected)
        if critical:
            # Load optional dependencies only when requested.
            import psycopg  # noqa: PLC0415

            # Load optional dependencies only when requested.
            from queuecumber.settings import IdentitySettings  # noqa: PLC0415

            with psycopg.connect(IdentitySettings().dsn.get_secret_value()) as conn:
                conn.execute("delete from queuecumber.sessions")
                pointer.replace(root / "current")
        else:
            pointer.replace(root / "current")


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("source", type=Path)
    cli.add_argument("root", type=Path)
    cli.add_argument("sha256")
    cli.add_argument("--critical", action="store_true")
    args = cli.parse_args()
    install(args.source, args.root, args.sha256, critical=args.critical)
