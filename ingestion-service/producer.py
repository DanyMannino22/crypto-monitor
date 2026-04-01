import pika
import requests
import json
import time
import sys

# --- CONFIGURAZIONE ---
# Queste credenziali devono corrispondere a quelle nel tuo docker-compose.yml
RABBIT_HOST = 'localhost'
RABBIT_USER = 'user'
RABBIT_PASS = 'password'
QUEUE_NAME = 'crypto_prices'
COIN_ID = 'bitcoin'
# Intervallo in secondi (30 è più sicuro per evitare il Rate Limit dell'API gratuita)
FETCH_INTERVAL = 30 

def get_crypto_price(coin_id):
    """Recupera il prezzo da CoinGecko con gestione degli errori."""
    url = f"https://api.coingecko.com/api/v3/simple/price?ids={coin_id}&vs_currencies=usd"
    try:
        response = requests.get(url, timeout=10)
        
        # Se l'API restituisce 429 (Too Many Requests), avvisa l'utente
        if response.status_code == 429:
            print("[!] Errore: Rate Limit raggiunto. Aspetto il prossimo ciclo...")
            return None
            
        response.raise_for_status() # Solleva eccezione per altri errori HTTP (4xx, 5xx)
        data = response.json()
        
        if coin_id in data:
            return data[coin_id]['usd']
        else:
            print(f"[!] Errore: Chiave '{coin_id}' non trovata nel JSON dell'API.")
            return None
            
    except requests.exceptions.RequestException as e:
        print(f"[!] Errore di rete/API: {e}")
        return None

def main():
    # 1. Configurazione Autenticazione RabbitMQ
    credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    parameters = pika.ConnectionParameters(host=RABBIT_HOST, credentials=credentials)
    
    try:
        # 2. Connessione al Broker
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        # 3. Dichiarazione della coda
        channel.queue_declare(queue=QUEUE_NAME)
        
        print(f"[*] Ingestion Service avviato. Invio dati ogni {FETCH_INTERVAL}s...")
        print("[*] Premi CTRL+C per fermare il servizio.")

        while True:
            price = get_crypto_price(COIN_ID)
            
            if price is not None:
                payload = {
                    "symbol": "BTC",
                    "price": price,
                    "timestamp": time.time()
                }
                
                # 4. Invio del messaggio alla coda
                channel.basic_publish(
                    exchange='',
                    routing_key=QUEUE_NAME,
                    body=json.dumps(payload)
                )
                
                print(f" [x] Inviato a RabbitMQ: {payload}")
            
            # Attesa per rispettare i limiti dell'API
            time.sleep(FETCH_INTERVAL)

    except pika.exceptions.AMQPConnectionError:
        print("[!] Errore: Impossibile connettersi a RabbitMQ. Assicurati che Docker sia attivo.")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n[*] Servizio interrotto dall'utente. Chiusura...")
        if 'connection' in locals() and connection.is_open:
            connection.close()
        sys.exit(0)

if __name__ == "__main__":
    main()