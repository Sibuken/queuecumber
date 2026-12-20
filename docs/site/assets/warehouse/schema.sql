CREATE TABLE IF NOT EXISTS public.orders (
    order_id text PRIMARY KEY,
    units integer NOT NULL CHECK (units > 0),
    run_id uuid
);
