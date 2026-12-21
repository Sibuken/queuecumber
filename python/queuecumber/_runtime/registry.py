# SPDX-FileCopyrightText: Queuecumber contributors

"""Resolve a trusted deployment setting once, separately from client imports."""

from functools import cache
from importlib import import_module

from queuecumber.app import App
from queuecumber.settings import application_settings

_EXAMPLES = {
    "batch": "examples.vm_batch:app",
    "diagnostics": "examples.lab.diagnostics:app",
    "release": "examples.lab.release:app",
    "runtime": "examples.lab.runtime:app",
    "scheduler": "examples.scheduler:app",
    "snapshot": "examples.snapshot:app",
}


def load_app(target: str) -> App:
    """Import a trusted application registry by module and attribute."""
    module, _, attribute = _EXAMPLES.get(target, target).partition(":")
    if not attribute.isidentifier() or not all(
        part.isidentifier() for part in module.split(".")
    ):
        msg = "QUEUECUMBER_APP must be module:attribute or an example name"
        raise ValueError(msg)
    application = getattr(import_module(module), attribute)
    if not isinstance(application, App):
        msg = "QUEUECUMBER_APP must reference a queuecumber.App"
        raise TypeError(msg)
    return application


@cache
def get_app() -> App:
    """Resolve the configured application registry."""
    return load_app(application_settings().app)
