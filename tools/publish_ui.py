"""Install a verified release from a trusted CI artifact. Keep old directories for rollback."""

import argparse
import hashlib
import json
import re
import tempfile
from pathlib import Path


def install(source: Path, root: Path, expected: str, critical: bool = False):
    manifest = (source / "bundle.json").read_bytes()
    if source.is_symlink() or hashlib.sha256(manifest).hexdigest() != expected:
        raise ValueError("untrusted manifest")
    data = json.loads(manifest)
    if not data["apiMin"] <= 1 <= data["apiMax"] or "index.html" not in data["files"]:
        raise ValueError("unsupported bundle")
    root.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        staged = Path(tmp) / "bundle"
        (staged / "assets").mkdir(parents=True)
        for name, digest in data["files"].items():
            if name != "index.html" and not re.fullmatch(
                r"assets/[\w.-]+-[\w-]{8,}\.(css|js)", name
            ):
                raise ValueError("invalid asset")
            path = source / name
            if path.resolve() != source.resolve() / name:
                raise ValueError("asset link")
            content = path.read_bytes()
            if hashlib.sha256(content).hexdigest() != digest:
                raise ValueError("asset integrity")
            (staged / name).write_bytes(content)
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
                    raise ValueError("modified release")
        pointer = Path(tmp) / "current"
        pointer.write_text(expected)
        if critical:
            import psycopg

            from queuecumber.settings import IdentitySettings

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
    install(args.source, args.root, args.sha256, args.critical)
