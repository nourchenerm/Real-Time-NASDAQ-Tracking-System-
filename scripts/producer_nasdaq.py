# producer_nasdaq.py
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import yfinance as yf
import json
import time
from datetime import datetime
import sys

# Configuration
KAFKA_BROKER = 'kafka:9092'
KAFKA_TOPIC = 'nasdaq-stocks'
SYMBOLS = ['AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN', 'NVDA', 'META']
INTERVAL_SECONDS = 15

def wait_for_kafka(max_retries=30, retry_delay=2):
    """Attendre que Kafka soit prêt"""
    print("🔍 Attente de Kafka...")
    for i in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                request_timeout_ms=5000
            )
            producer.close()
            print("✅ Kafka est prêt !")
            return True
        except NoBrokersAvailable:
            print(f"⏳ Tentative {i+1}/{max_retries} - Kafka pas encore prêt...")
            time.sleep(retry_delay)
    
    print("❌ Impossible de se connecter à Kafka")
    return False

def create_producer():
    """Créer le producer Kafka"""
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: v.encode('utf-8') if v else None,
        acks='all',
        retries=3,
        max_in_flight_requests_per_connection=1
    )

def extract_stock_data(symbol):
    """Extraire les données d'une action"""
    try:
        stock = yf.Ticker(symbol)
        hist = stock.history(period="1d", interval="1m")
        
        if hist.empty:
            return None
        
        last_data = hist.iloc[-1]
        
        message = {
            "symbol": symbol,
            "timestamp": datetime.now().isoformat(),
            "price": float(last_data['Close']),
            "open": float(last_data['Open']),
            "high": float(last_data['High']),
            "low": float(last_data['Low']),
            "volume": int(last_data['Volume']),
            "source": "yahoo_finance"
        }
        
        return message
    
    except Exception as e:
        print(f"❌ Erreur pour {symbol}: {e}")
        return None

def main():
    """Fonction principale"""
    print("="*70)
    print("🚀 NASDAQ Stock Producer")
    print("="*70)
    
    # Attendre Kafka
    if not wait_for_kafka():
        sys.exit(1)
    
    # Créer le producer
    producer = create_producer()
    
    print(f"\n📊 Topic: {KAFKA_TOPIC}")
    print(f"🏢 Actions: {', '.join(SYMBOLS)}")
    print(f"⏱️  Intervalle: {INTERVAL_SECONDS}s")
    print(f"{'='*70}\n")
    
    iteration = 0
    
    try:
        while True:
            iteration += 1
            timestamp = datetime.now().strftime('%H:%M:%S')
            
            print(f"[{timestamp}] Itération #{iteration}")
            
            success_count = 0
            
            for symbol in SYMBOLS:
                message = extract_stock_data(symbol)
                
                if message:
                    try:
                        future = producer.send(
                            KAFKA_TOPIC,
                            key=symbol,
                            value=message
                        )
                        
                        record_metadata = future.get(timeout=10)
                        
                        print(f"  ✅ {symbol:6} | ${message['price']:>8.2f} | "
                              f"Partition: {record_metadata.partition} | "
                              f"Offset: {record_metadata.offset}")
                        
                        success_count += 1
                        
                    except Exception as e:
                        print(f"  ❌ {symbol:6} | Erreur Kafka: {e}")
                else:
                    print(f"  ⚠️  {symbol:6} | Pas de données disponibles")
            
            print(f"  📊 Résumé: {success_count}/{len(SYMBOLS)} messages envoyés\n")
            
            # Sauvegarder dans un fichier local (backup)
            with open('/opt/data/last_extraction.json', 'w') as f:
                json.dump({
                    'timestamp': datetime.now().isoformat(),
                    'iteration': iteration,
                    'success_count': success_count
                }, f, indent=2)
            
            time.sleep(INTERVAL_SECONDS)
    
    except KeyboardInterrupt:
        print(f"\n\n🛑 Arrêt du producer...")
        print(f"✅ Total d'itérations: {iteration}")
    
    finally:
        producer.close()
        print("👋 Producer fermé proprement")

if __name__ == "__main__":
    main()