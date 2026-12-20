# SPDX-FileCopyrightText: Queuecumber contributors

"""List only runnable test factories. Keep external drivers out of SDK imports."""

import json
from dataclasses import asdict

from .postgres import Postgres

FACTORIES = (Postgres,)


if __name__ == "__main__":
    print(json.dumps([asdict(factory.capabilities) for factory in FACTORIES], indent=2))
