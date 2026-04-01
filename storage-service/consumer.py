import pika
import json
import sys
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

# --- CONFIGURAZIONE ---
# RabbitMQ
RABBIT_HOST = 'localhost'
RABBIT_USER = 'user'
RABBIT_PASS = 'password'
QUEUE_NAME = 'crypto_prices'

# InfluxDB (Deve coincidere con il docker-compose)
INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "my-super-secret-token" # Nel compose avevamo messo my-password123
INFLUX_ORG = "my-org"
INFLUX_BUCKET = "crypto-bucket"

# Setup Client InfluxDB
client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = client.write_api(write_options=SYNCHRONOUS)

def callback(ch, method, properties, body):
    """Funzione chiamata ogni volta che arriva un messaggio da RabbitMQ."""
    try:
        data = json.loads(body)
        print(f" [<-] Ricevuto: {data}")

        # Creazione del punto dati per il database temporale
        point = Point("crypto_price") \
            .tag("symbol", data['symbol']) \
            .field("price", float(data['price'])) \
            .time(int(data['timestamp'] * 10**9), WritePrecision.NS)
            # Usiamo il timestamp generato dal Producer!


        # Scrittura su InfluxDB
        write_api.write(bucket=INFLUX_BUCKET, record=point)
        print(f" [OK] Salvato su InfluxDB")

    except Exception as e:
        print(f"[!] Errore durante l'elaborazione: {e}")

def main():
    # Connessione a RabbitMQ
    credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    parameters = pika.ConnectionParameters(host=RABBIT_HOST, credentials=credentials)
    
    try:
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE_NAME)

        # "Ascolta" la coda e chiama la funzione 'callback' per ogni messaggio
        channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback, auto_ack=True)

        print(' [*] In attesa di messaggi. Premi CTRL+C per uscire.')
        channel.start_consuming()

    except Exception as e:
        print(f"[!] Errore connessione Consumer: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()