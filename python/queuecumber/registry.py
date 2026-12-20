"""Resolve a trusted deployment setting once, separately from client imports."""

from functools import cache
from importlib import import_module

from .app import App
from .settings import application_settings

_EXAMPLES = {
    "batch": "examples.vm_batch:app",
    "diagnostics": "examples.lab.diagnostics:app",
    "release": "examples.lab.release:app",
    "runtime": "examples.lab.runtime:app",
    "scheduler": "examples.scheduler:app",
    "snapshot": "examples.snapshot:app",
}


def load_app(target: str) -> App:
    module, _, attribute = _EXAMPLES.get(target, target).partition(":")
    if not attribute.isidentifier() or not all(
        part.isidentifier() for part in module.split(".")
    ):
        raise ValueError("QUEUECUMBER_APP must be module:attribute or an example name")
    application = getattr(import_module(module), attribute)
    if not isinstance(application, App):
        raise TypeError("QUEUECUMBER_APP must reference a queuecumber.App")
    return application


@cache
def get_app() -> App:
    return load_app(application_settings().app)
