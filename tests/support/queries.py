def one(db, sql, *params):
    return db.execute(sql, params).fetchone()[0]


def status(db, r):
    return one(db, "select status from runs where run_id=%s", r)


def events(db, r):
    return one(
        db, "select jsonb_agg(data order by seq) from history where run_id=%s", r
    )


def children(db, r):
    return one(
        db,
        "select array_agg(child::text order by ordinal) from children where parent=%s",
        r,
    )
