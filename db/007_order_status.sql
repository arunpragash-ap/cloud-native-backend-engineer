ALTER TABLE fulfillment.orders ADD CONSTRAINT orders_status_lifecycle
    CHECK (status IN ('pending', 'inventory_reserved', 'payment_confirmed', 'processing',
                      'shipped', 'delivered', 'cancelled', 'failed', 'partially_fulfilled'));
