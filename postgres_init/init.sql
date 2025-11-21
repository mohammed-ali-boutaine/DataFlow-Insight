-- Initialize DataFlow Insight Database
-- This script creates the necessary tables for storing streaming predictions

-- Create predictions table
CREATE TABLE IF NOT EXISTS predictions (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR(50) NOT NULL,
    order_timestamp TIMESTAMP,
    market VARCHAR(50),
    order_region VARCHAR(100),
    order_country VARCHAR(100),
    shipping_mode VARCHAR(50),
    days_scheduled DOUBLE PRECISION,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    prediction INTEGER,
    prediction_label VARCHAR(50),
    probability_on_time DOUBLE PRECISION,
    probability_late DOUBLE PRECISION,
    processing_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_predictions_order_id ON predictions(order_id);
CREATE INDEX IF NOT EXISTS idx_predictions_timestamp ON predictions(order_timestamp);
CREATE INDEX IF NOT EXISTS idx_predictions_market ON predictions(market);
CREATE INDEX IF NOT EXISTS idx_predictions_shipping_mode ON predictions(shipping_mode);
CREATE INDEX IF NOT EXISTS idx_predictions_prediction ON predictions(prediction);
CREATE INDEX IF NOT EXISTS idx_predictions_processing_timestamp ON predictions(processing_timestamp);

-- Create view for late delivery analysis
CREATE OR REPLACE VIEW late_delivery_analysis AS
SELECT 
    market,
    shipping_mode,
    COUNT(*) as total_orders,
    SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as late_deliveries,
    SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as on_time_deliveries,
    ROUND(AVG(probability_late)::numeric, 4) as avg_risk_score,
    ROUND(AVG(days_scheduled)::numeric, 2) as avg_days_scheduled
FROM predictions
GROUP BY market, shipping_mode
ORDER BY late_deliveries DESC;

-- Create view for real-time statistics
CREATE OR REPLACE VIEW realtime_statistics AS
SELECT 
    DATE_TRUNC('hour', processing_timestamp) as hour,
    COUNT(*) as total_orders,
    SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as late_deliveries,
    SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as on_time_deliveries,
    ROUND(AVG(probability_late)::numeric, 4) as avg_risk_score
FROM predictions
WHERE processing_timestamp >= NOW() - INTERVAL '24 hours'
GROUP BY DATE_TRUNC('hour', processing_timestamp)
ORDER BY hour DESC;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO dataflow_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO dataflow_user;

-- Log initialization
DO $$
BEGIN
    RAISE NOTICE 'DataFlow Insight database initialized successfully';
END $$;
