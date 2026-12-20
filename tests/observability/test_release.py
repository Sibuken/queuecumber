import hashlib
import json
from pathlib import Path

import pytest

from tools.publish_ui import install


def test_ac607_release(tmp_path: Path):
    source, root = tmp_path / "src", tmp_path / "panel"
    source.mkdir()

    def prepare(version: int):
        data = json.dumps(
            dict(
                apiMin=version,
                apiMax=version,
                files={"index.html": hashlib.sha256(b"ok").hexdigest()},
            )
        ).encode()
        (source / "bundle.json").write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    pin = prepare(1)
    html = source / "index.html"
    html.write_text("ok")
    install(source, root, pin)
    html.write_text("corrupt")
    with pytest.raises(ValueError):
        install(source, root, pin)
    html.write_text("ok")
    invalid = prepare(2)
    with pytest.raises(ValueError):
        install(source, root, invalid)
    with pytest.raises(ValueError):
        install(source, root, pin)
    assert (root / "current").read_text() == pin
