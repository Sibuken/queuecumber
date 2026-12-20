# SPDX-FileCopyrightText: Queuecumber contributors

"""Seed the disposable warehouse database and verify each workload."""

import psycopg

from examples.application import client
from examples.settings import BusinessSettings
from examples.workloads.cpu_bound import BAR_MM, plan
from examples.workloads.io_bound import backlog
from examples.workloads.mixed import propose
from queuecumber.settings import JournalSettings


def seed() -> None:
    """Populate the example inventory."""
    with psycopg.connect(BusinessSettings().dsn.get_secret_value()) as db:
        db.execute("""create table cut_requests (
            id serial primary key, warehouse text, grade text,
            length_mm integer check (length_mm > 0), pending boolean)""")
        db.execute("""insert into cut_requests(warehouse,grade,length_mm,pending) values
            ('east','S235',8100,true), ('east','S235',7200,true),
            ('west','S235',4800,true), ('west','S355',3900,true),
            ('east','S235',3900,false)""")


async def run(mode: str) -> None:
    """Check cutting plans and the worker pools used for each workload."""
    if mode != "cpu":
        seed()
    async with client() as sdk:
        if mode in ("io", "check"):
            stock = await sdk.start(backlog, "S235")
            lengths = await stock.result(timeout=20)
            if lengths != [8100, 7200, 4800]:
                msg = "Unexpected board lengths"
                raise RuntimeError(msg)
            print("Pending S235 cuts (mm):", lengths)
        if mode in ("cpu", "check"):
            offline = await sdk.start(plan, [8100, 7200, 4800])
            cuts = await offline.result(timeout=20)
            if cuts != [7200, 4800]:
                msg = "Unexpected cutting plan"
                raise RuntimeError(msg)
            print("Offline plan (mm):", cuts)
        if mode in ("mixed", "check"):
            live = await sdk.start(propose, "S235")
            cuts = await live.result(timeout=20)
            if cuts != [7200, 4800]:
                msg = "Unexpected mixed workload result"
                raise RuntimeError(msg)
            print("Live plan (mm):", cuts, "Unused (mm):", BAR_MM - sum(cuts))
            with psycopg.connect(JournalSettings().dsn.get_secret_value()) as db:
                rows = db.execute(
                    """select distinct step_id, pool from queuecumber.commands
                    where run_id=%s and step_id <> '' order by step_id""",
                    (live.run_id,),
                ).fetchall()
                if rows != [("s1", "async_io"), ("s2", "isolated")]:
                    msg = f"Unexpected execution pools, got {rows!r}"
                    raise RuntimeError(msg)
                print("Recorded steps:", rows)
