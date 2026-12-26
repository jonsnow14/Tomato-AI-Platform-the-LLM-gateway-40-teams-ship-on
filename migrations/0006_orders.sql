-- Phase 8. Mock orders for the refund agent. Row 1001 is the seeded refundable order.

CREATE TABLE orders (
    id text PRIMARY KEY,
    customer_name text NOT NULL,
    phone text NOT NULL,
    email text NOT NULL,
    amount_inr numeric NOT NULL,
    status text NOT NULL,
    refundable boolean NOT NULL,
    CONSTRAINT orders_id_check CHECK (length(id) > 0),
    CONSTRAINT orders_amount_check CHECK (amount_inr >= 0)
);

INSERT INTO orders (id, customer_name, phone, email, amount_inr, status, refundable)
VALUES ('1001', 'Asha Rao', '9876543210', 'asha.rao@example.com', 499.00, 'delivered', true);
