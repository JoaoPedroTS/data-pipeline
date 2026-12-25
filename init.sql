-- Tabela 'cafes'
CREATE TABLE IF NOT EXISTS cafes_tables (
    id TEXT,
    name TEXT,
    location TEXT,
    seats TEXT,
    min_seats INTEGER,
    max_seats INTEGER,
    avg_seats INTEGER,
    has_sockets BOOLEAN,
    has_toilet BOOLEAN,
    has_wifi BOOLEAN,
    can_take_calls BOOLEAN,
    establishment_type TEXT
);

-- Tabela para itens do menu
CREATE TABLE IF NOT EXISTS menu_items (
    id TEXT,
    name TEXT,
    category TEXT,
    price DOUBLE PRECISION,
    cost DOUBLE PRECISION,
    gross_margin DOUBLE PRECISION,
    margin_percentage DOUBLE PRECISION,
    price_category TEXT
);

-- Tabela de pedidos
CREATE TABLE IF NOT EXISTS orders_table (
    id TEXT,
    cafe_id TEXT,
    payment_method TEXT,
    created_at TIMESTAMP,
    order_date TEXT,
    order_hour INTEGER,
    day_of_week TEXT,
    month_name TEXT,
    day_period TEXT
);

-- Tabela de itens dos pedidos
CREATE TABLE IF NOT EXISTS orders_items_table (
    id TEXT,
    order_id TEXT,
    menu_items_id TEXT,
    quantity INTEGER,
    unit_price DOUBLE PRECISION,
    total_price DOUBLE PRECISION
);