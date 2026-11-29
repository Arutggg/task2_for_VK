-- справочник клиентов: часто меняется (переезд, статус, сегмент)
CREATE TABLE public.customers (
    customer_id  BIGSERIAL PRIMARY KEY,
    full_name    TEXT        NOT NULL,
    city         TEXT        NOT NULL,
    status       TEXT        NOT NULL,   -- active / blocked / closed
    segment      TEXT        NOT NULL,   -- mass / premium
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- полный before-образ в WAL - нужен Debezium для update/delete
ALTER TABLE public.customers REPLICA IDENTITY FULL;

INSERT INTO public.customers (full_name, city, status, segment) VALUES
 ('Иванов Иван',     'Москва',          'active', 'mass'),
 ('Петрова Анна',    'Казань',          'active', 'premium'),
 ('Сидоров Пётр',    'Екатеринбург',    'active', 'mass'),
 ('Кузнецова Мария', 'Санкт-Петербург', 'active', 'mass');

CREATE PUBLICATION dbz_publication FOR TABLE public.customers;
