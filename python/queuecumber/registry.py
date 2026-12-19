"""Only locally configured application registries may supply code."""

import os

if os.getenv("QUEUECUMBER_APP") == "scheduler":
    from examples.scheduler import app as app
elif os.getenv("QUEUECUMBER_APP") == "batch":
    from examples.vm_batch import app as app
elif os.getenv("QUEUECUMBER_APP") == "runtime":
    from examples.runtime import app as app
else:
    from examples.snapshot import app as app
