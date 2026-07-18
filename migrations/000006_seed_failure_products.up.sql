INSERT INTO products (id, name, price, available) VALUES
('00000000-0000-0000-0000-000000000002', 'Transient Failure Product', 1000, true),
('00000000-0000-0000-0000-000000000003', 'DLQ Fatal Failure Product', 2000, true)
ON CONFLICT (id) DO NOTHING;
