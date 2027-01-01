# SPDX-FileCopyrightText: Queuecumber contributors

"""Trusted application provider for the isolated integration journal."""

import os
import subprocess
from pathlib import Path

import psycopg
from resources import app

from queuecumber.subscriptions import Credentials, SecretRequest, SecretUnavailable


def rsa_fixture(key: Path, action: str, data: bytes) -> bytes:
    """Use the lab's OpenSSL installation with a disposable application key."""
    return subprocess.run(  # noqa: S603 - Fixed local test setup.
        [  # noqa: S607 - Same test tool as the TLS lab.
            "openssl",
            "pkeyutl",
            action,
            "-inkey",
            str(key),
            "-pkeyopt",
            "rsa_padding_mode:oaep",
            "-pkeyopt",
            "rsa_oaep_md:sha256",
        ],
        input=data,
        capture_output=True,
        check=True,
        timeout=3,
    ).stdout


@app.secret_provider("application")
async def account(ref: SecretRequest) -> Credentials:
    """Verify that only scoped public fields and app settings arrive here."""
    if (
        "QUEUECUMBER_DSN" in os.environ
        or (ref.namespace, ref.tenant, ref.source_id) != ("cloud", "test", "east")
        or ref.host != "127.0.0.1"
        or ref.subscription != "resources"
        or ref.virtual_host != "/"
        or ref.tls_profile != "local"
    ):
        raise PermissionError
    if ref.version == "broken":
        message = "private-value"
        raise ValueError(message)
    async with await psycopg.AsyncConnection.connect(
        os.environ["APPLICATION_DSN"],
    ) as db:
        cursor = await db.execute(
            "select username,ciphertext from public.accounts "
            "where tenant=%s and secret=%s and version=%s",
            (ref.tenant, ref.id, ref.version),
        )
        row = await cursor.fetchone()
        if row is None:
            raise SecretUnavailable
        await db.execute("insert into public.lookups values(%s)", (ref.version,))
    password = rsa_fixture(Path(os.environ["ACCOUNT_KEY"]), "-decrypt", row[1]).decode()
    print(password)  # noqa: T201 - Exercise accidental stdout redaction.
    return Credentials(row[0], password)
