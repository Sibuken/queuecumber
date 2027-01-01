# SPDX-FileCopyrightText: Queuecumber contributors
# ruff: noqa: PT009, PT027 - Keep the offline checks runnable with the standard library.

"""Run the native plan against local JSON fixtures without any services."""

import json
import unittest
from unittest.mock import patch

from examples.oslo import InstanceCreated, demo, events
from examples.oslo.fixtures import MESSAGE, VM, sample
from queuecumber import schema_id


def fixture(name: str) -> dict:
    """Load a fresh copy for each check."""
    return json.loads(sample(name))


class NovaNotifications(unittest.TestCase):
    """Check both independent dimensions with the worker's own evaluator."""

    def test_formats(self) -> None:
        """All four variants map to a closed, typed signal for any source."""
        for name, project in [
            ("legacy", "2" * 32),
            ("legacy-v2", "2" * 32),
            ("versioned", "1" * 32),
            ("versioned-v2", "1" * 32),
        ]:
            for region in ("east", "west", "third"):
                with self.subTest(sample=name, installation=region):
                    self.assertEqual(
                        events.test(body=fixture(name), source_id=region),
                        {
                            "outcome": "signal",
                            "schema_id": schema_id(InstanceCreated),
                            "workflow_id": f"vm/{region}/{VM}",
                            "signal_id": f'["{region}","{MESSAGE}"]',
                            "payload": {
                                "installation_id": region,
                                "instance_id": VM,
                                "project_id": project,
                                "state": "active",
                            },
                        },
                    )

    def test_unrelated_event(self) -> None:
        """Ignore an unrelated notification even when the payload has no VM ID."""
        self.assertEqual(
            events.test(body=fixture("unrelated"), source_id="east"),
            {"outcome": "ignore"},
        )

    def test_invalid_notifications(self) -> None:
        """Reject damaged envelopes, unsupported versions and missing addresses."""
        wrapped = fixture("versioned-v2")
        unversioned = fixture("versioned")
        del unversioned["payload"]["nova_object.version"]
        for name, body in {
            "invalid nested JSON": fixture("broken-v2"),
            "unsupported major": fixture("unknown-major"),
            "missing uuid": fixture("missing-id"),
            "unknown transport": {**wrapped, "oslo.version": "3.0"},
            "malformed wrapper over a valid direct event": {
                **fixture("legacy"),
                **fixture("broken-v2"),
            },
            "non-string message": {**wrapped, "oslo.message": fixture("versioned")},
            "missing version": {"oslo.message": wrapped["oslo.message"]},
            "missing message": {"oslo.version": "2.0"},
            "missing type": {"message_id": MESSAGE},
            "empty type": {"event_type": ""},
            "wrong type": {"event_type": ["instance.create.end"]},
            "missing payload version": unversioned,
        }.items():
            with self.subTest(sample=name):
                self.assertEqual(
                    events.test(body=body, source_id="east")["outcome"],
                    "invalid",
                )

    def test_inner_identity(self) -> None:
        """Only the notification inside the envelope supplies the identity."""
        body = {
            **fixture("versioned-v2"),
            "message_id": "outer-id",
            "event_type": "ignored",
        }
        projection = events.test(body=body, source_id="east")
        self.assertEqual(projection["signal_id"], f'["east","{MESSAGE}"]')

    def test_setup_errors_do_not_echo_provider_data(self) -> None:
        """A third-party exception might contain a connection string or an event."""
        with (
            patch.object(demo, "local_services", side_effect=OSError("private-value")),
            self.assertRaises(SystemExit) as failure,
        ):
            demo.main()
        self.assertIn("OSError", str(failure.exception))
        self.assertNotIn("private-value", str(failure.exception))
        self.assertTrue(failure.exception.__suppress_context__)

    def test_large_extra_field(self) -> None:
        """A large provider-specific field must not change the projection."""
        for name in ("legacy", "legacy-v2", "versioned", "versioned-v2"):
            with self.subTest(sample=name):
                body = fixture(name)
                expected = events.test(body=body, source_id="east")
                inner = (
                    json.loads(body["oslo.message"]) if "oslo.message" in body else body
                )
                inner["payload"]["unused"] = "x" * (128 * 1024)
                if inner is not body:
                    body["oslo.message"] = json.dumps(inner)
                self.assertEqual(events.test(body=body, source_id="east"), expected)

    def test_required_fields(self) -> None:
        """A missing or empty field must never produce a partial address."""
        for name, vm_key in [("legacy", "instance_id"), ("versioned", "uuid")]:
            for key in ("message_id", vm_key, "tenant_id", "state"):
                for bad in (None, "", 42):
                    with self.subTest(sample=name, field=key, bad=bad):
                        event = fixture(name)
                        payload = event["payload"]
                        data = payload.get("nova_object.data", payload)
                        obj = event if key == "message_id" else data
                        if bad is None:
                            del obj[key]
                        else:
                            obj[key] = bad
                        self.assertEqual(
                            events.test(body=event, source_id="east")["outcome"],
                            "invalid",
                        )


if __name__ == "__main__":
    unittest.main()
