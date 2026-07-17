CREATE OR REPLACE VIEW weather_summary AS
SELECT city, AVG(temperature) AS avg_temperature
FROM weather_data
GROUP BY city;
