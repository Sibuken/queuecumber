import asyncio
import json
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from examples.settings import LabSettings


class FakeCloud:
    def __init__(self):
        url = urlsplit(LabSettings().cloud_url)
        if not url.hostname:
            raise ValueError("CLOUD_URL")
        self.http = HTTPConnection(url.hostname, url.port, timeout=45)

    def request(self, path: str, **body):
        self.http.request("POST", "/" + path, json.dumps(body))
        response = self.http.getresponse()
        if response.status != 200:
            raise RuntimeError(response.status)
        return json.load(response)

    async def create_snapshot(
        self, volume_id: str, idempotency_key: str | None = None
    ) -> str:
        return await asyncio.to_thread(
            self.request, "create", volume=volume_id, key=idempotency_key
        )

    async def lookup(self, volume: str) -> str:
        from queuecumber import EffectAbsent, UnknownEffect

        evidence = await asyncio.to_thread(self.request, "lookup", volume=volume)
        if evidence == "ABSENT":
            raise EffectAbsent("confirmed by simulator")
        if not evidence:
            raise UnknownEffect()
        return evidence

    async def get_snapshot_status(self, snapshot_id: str) -> str:
        return await asyncio.to_thread(self.request, "status", snapshot=snapshot_id)


@asynccontextmanager
async def open_cloud() -> AsyncGenerator[FakeCloud]:
    client = FakeCloud()
    try:
        yield client
    finally:
        client.http.close()


class Cloud(BaseHTTPRequestHandler):
    lock = threading.Lock()
    calls: list[dict] = []
    resources: dict = {}
    receipts: dict = {}
    gate = threading.Event()
    gate.set()

    def do_POST(self) -> None:
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.lock:
            if self.path == "/reset":
                self.calls.clear()
                self.resources.clear()
                self.receipts.clear()
                self.gate.clear() if data.get("hold") else self.gate.set()
                result = True
            elif self.path == "/stats":
                result = dict(
                    create_calls=sum("volume" in c for c in self.calls),
                    status_calls=sum("snapshot" in c for c in self.calls),
                    resources_created=len(self.resources),
                    log=self.calls.copy(),
                )
            elif self.path == "/create":
                self.calls.append(data)
                key = data["key"] or len(self.calls)
                result = self.resources.setdefault(
                    key, "snap-" + str(42 + len(self.resources))
                )
                self.receipts[data["volume"]] = result
            elif self.path == "/lookup":
                # Only this simulator can attest absence in its atomic ledger.
                result = (
                    self.receipts.get(data["volume"], "ABSENT")
                    if self.gate.is_set()
                    else None
                )
            elif self.path == "/status" and data["snapshot"] in self.resources.values():
                self.calls.append(data)
                result = (
                    "creating"
                    if sum("snapshot" in c for c in self.calls) == 1
                    else "available"
                )
            elif self.path == "/release":
                self.gate.set()
                result = True
            else:
                self.send_error(400)
                return
        if self.path == "/create" and not self.gate.wait(40):
            self.send_error(504)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(result).encode())


if __name__ == "__main__":
    ThreadingHTTPServer(("", 8000), Cloud).serve_forever()
