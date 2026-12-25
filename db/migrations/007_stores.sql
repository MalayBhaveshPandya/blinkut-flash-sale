CREATE TABLE IF NOT EXISTS stores (
    store_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    city TEXT NOT NULL DEFAULT 'Mumbai',
    lat DOUBLE PRECISION NOT NULL,
    lng DOUBLE PRECISION NOT NULL,
    service_radius_km DOUBLE PRECISION NOT NULL DEFAULT 15.0,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO stores (store_id, name, city, lat, lng, service_radius_km, is_active)
VALUES
    ('store-1', 'Blinkut Andheri West', 'Mumbai', 19.1197, 72.8464, 15.0, TRUE),
    ('store-2', 'Blinkut Bandra West', 'Mumbai', 19.0596, 72.8295, 15.0, TRUE),
    ('store-3', 'Blinkut Powai', 'Mumbai', 19.1176, 72.9060, 15.0, TRUE),
    ('store-4', 'Blinkut Lower Parel', 'Mumbai', 18.9977, 72.8376, 15.0, TRUE),
    ('store-5', 'Blinkut Borivali West', 'Mumbai', 19.2307, 72.8567, 15.0, TRUE)
ON CONFLICT (store_id) DO NOTHING;
