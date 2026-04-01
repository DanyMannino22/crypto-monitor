# Crypto Real-Time Monitor 🚀
Sistema di monitoraggio prezzi cripto basato su microservizi, RabbitMQ e InfluxDB.

## Architettura
- **Ingestion Service**: Producer Python che recupera dati da CoinGecko API.
- **Message Broker**: RabbitMQ per il disaccoppiamento dei servizi.
- **Storage Service**: Consumer Python che salva i dati su InfluxDB.
- **Visualization**: Dashboard Grafana per il monitoraggio real-time.

## Come avviarlo
1. Assicurati di avere Docker e Docker Compose installati.
2. Clona la repository.
3. Avvia l'infrastruttura: `docker-compose up -d`.
4. Avvia i microservizi (Ingestion e Storage) nei rispettivi virtual env.