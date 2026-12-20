# SPDX-FileCopyrightText: Queuecumber contributors

"""Print a packaged operator script without opening a database connection."""

import argparse
import sys

from . import SCRIPTS, script


def main() -> None:
    """Write a named SQL script to standard output."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("script", choices=SCRIPTS)
    args = parser.parse_args()
    sys.stdout.write(script(args.script))


if __name__ == "__main__":
    main()
