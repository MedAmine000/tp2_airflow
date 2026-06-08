CREATE TABLE IF NOT EXISTS meteo (
    id SERIAL PRIMARY KEY,
    ville VARCHAR(100) NOT NULL,
    temperature NUMERIC(5,2) NOT NULL,
    humidite INTEGER NOT NULL,
    date_mesure DATE NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);
