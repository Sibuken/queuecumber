# SPDX-FileCopyrightText: Queuecumber contributors

"""One bounded delivery loop per configured target, independent of workers."""

import json
import sys
import time
from http import HTTPStatus
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from threading import Thread
from urllib.parse import urlsplit

import psycopg

from .management import target
from .settings import NotificationSettings

MAX_ATTEMPTS = 3


def send(url: str, message: dict) -> bool:
    """Post a notification to an allowed destination."""
    dest = urlsplit(url)
    if not dest.hostname or dest.username or dest.fragment:
        return False
    if dest.scheme == "https":
        client = HTTPSConnection(dest.hostname, dest.port, timeout=2)
    elif dest.scheme == "http" and dest.hostname == "127.0.0.1":
        client = HTTPConnection(dest.hostname, dest.port, timeout=2)
    else:
        return False
    try:
        client.request(
            "POST",
            dest.path or "/",
            json.dumps(message, default=str),
            {"Content-Type": "application/json"},
        )
        return (
            HTTPStatus.OK <= client.getresponse().status < HTTPStatus.MULTIPLE_CHOICES
        )
    finally:
        client.close()


def deliver(cluster: str, allowed: dict[str, str]) -> None:
    """Claim one event and record its delivery outcome."""
    c = target(cluster)
    # A claim commits before I/O. A crashed sender leaves a time-limited lease.
    c.execute(
        "update outbox set state='exhausted' where state='sending' and "
        "attempts>=3 and due<=now()",
    )
    item = c.execute(
        """
            with candidate as (select event_id from outbox o where due<=now()
            and state in ('pending','sending') and attempts<3 and
                destination=any(%s)
            and exists(select from destinations d where
                d.namespace=o.namespace and d.tenant=o.tenant and
                d.name=o.destination)
            order by due limit 1 for update skip locked)
            update outbox o set attempts=attempts+1,state='sending',due=now()
                +interval '15 seconds'
            from candidate a where a.event_id=o.event_id returning o.event_id,
                o.destination,o.kind,o.total,o.attempts
            """,
        (list(allowed),),
    ).fetchone()
    if not item:
        return
    attempts = item.pop("attempts")
    url = allowed[item.pop("destination")]
    try:
        ok = send(url, dict(cluster_id=cluster, **item))
    except HTTPException, OSError, ValueError:
        ok = False
    state = (
        "delivered" if ok else "exhausted" if attempts >= MAX_ATTEMPTS else "pending"
    )
    c.execute(
        "update outbox set state=%s,due=now()+%s*interval '250 milliseconds' "
        "where event_id=%s and attempts=%s",
        (state, 2**attempts, item["event_id"], attempts),
    )


def loop(cluster: str, allowed: dict[str, str]) -> None:
    """Process pending messages for one cluster."""
    while True:
        try:
            deliver(cluster, allowed)
        except psycopg.Error:
            time.sleep(1)
        time.sleep(0.1)


if __name__ == "__main__":
    for name, destinations in NotificationSettings().webhooks.items():
        urls = {key: value.get_secret_value() for key, value in destinations.items()}
        Thread(target=loop, args=(name, urls), daemon=True).start()
    sys.stdin.buffer.read(1)
