import time
import json
import pandas as pd
from kafka import KafkaProducer

# Initialize Kafka Producer
# The 'kafka' hostname is used because our services will run inside Docker's network.
producer = KafkaProducer(
    bootstrap_servers='kafka:29092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

KAFKA_TOPIC = 'transactions'

def stream_transactions(file_path):
    """
    Reads transaction data from a CSV file and streams it to a Kafka topic.
    """
    print("Starting transaction stream...")
    try:
        df = pd.read_csv(file_path)
        
        while True: # Loop indefinitely to simulate a continuous stream
            for _, row in df.iterrows():
                transaction = row.to_dict()
                
                # Send the transaction to Kafka
                producer.send(KAFKA_TOPIC, transaction)
                
                print(f"Sent transaction: {transaction['V1']:.2f}, Amount: {transaction.get('Amount', 'N/A')}")
                
                # Simulate a real-world transaction rate
                time.sleep(1)
                
    except FileNotFoundError:
        print(f"Error: The file at {file_path} was not found.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    # Note: This script will run inside a Docker container, so the path should
    # be relative to the container's working directory.
    stream_transactions('/app/creditcard.csv')