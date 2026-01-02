-- Add a new column to test schema evolution
ALTER TABLE orders ADD COLUMN discount_amount DECIMAL(10,2) DEFAULT 0.00;

-- Update some records to trigger change detection
UPDATE orders SET discount_amount = 5.00 WHERE order_id <= 3;