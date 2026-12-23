-- Demo catalog. Only seeds an empty table, so it is safe to run more than once.
-- On a fresh database, product 1 (300000 IDR, name contains "lap") matches the k6/traffic_mix.js defaults.
INSERT INTO products (name, price_idr, stock)
SELECT name, price_idr, stock
FROM (
    VALUES
        ('Laptop Pro 14', 300000::BIGINT, 100000),
        ('Mechanical Keyboard', 75000::BIGINT, 5000),
        ('Wireless Mouse', 25000::BIGINT, 5000),
        ('USB-C Dock', 120000::BIGINT, 2000),
        ('Laptop Stand', 45000::BIGINT, 3000)
) AS seed(name, price_idr, stock)
WHERE NOT EXISTS (SELECT 1 FROM products);
