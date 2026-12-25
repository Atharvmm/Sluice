-- Only for a fresh local demo database. Never modify an existing publication.
BEGIN;
CREATE TABLE orders(id bigint PRIMARY KEY,value text NOT NULL);
CREATE TABLE order_items(LIKE orders INCLUDING ALL);
CREATE TABLE products(LIKE orders INCLUDING ALL);
CREATE TABLE price_history(LIKE orders INCLUDING ALL);
INSERT INTO orders VALUES (1,'new');
INSERT INTO order_items VALUES (1,'item-1');
INSERT INTO products VALUES (1,'product-1');
INSERT INTO price_history VALUES (1,'12.50');
CREATE PUBLICATION sluice FOR TABLE orders,order_items,products,price_history;
COMMIT;
