# SPDX-FileCopyrightText: Queuecumber contributors

"""Interrupt a worker during the recovery exercise."""

import os

import psycopg

from queuecumber.outbox import relay

with (
    psycopg.connect(os.environ["SOURCE"], autocommit=True) as source,
    psycopg.connect(os.environ["TARGET"], autocommit=True) as target,
):
    relay(source, target, after_commit=lambda: os._exit(42))
