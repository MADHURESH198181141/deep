import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
import configparser

# Load configuration
config = configparser.ConfigParser()
config.read('config.ini')

# If config not loaded (e.g., when run from outside directory), try absolute path
if not config.sections():
    import os
    config_path = os.path.join(os.path.dirname(__file__), 'config.ini')
    config.read(config_path)

# Kafka configuration
bootstrap_servers = config['kafka']['bootstrap_servers']
topic = config['kafka']['topic']

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=[bootstrap_servers],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def generate_patient_data(patient_id):
    """Generate simulated patient vitals data."""
    heart_rate = random.randint(60, 100)
    temperature = round(random.uniform(36.5, 37.5), 1)
    blood_pressure = f"{random.randint(110, 140)}/{random.randint(70, 90)}"
    oxygen_saturation = random.randint(95, 100)
    timestamp = datetime.now().isoformat()

    return {
        'patient_id': patient_id,
        'heart_rate': heart_rate,
        'temperature': temperature,
        'blood_pressure': blood_pressure,
        'oxygen_saturation': oxygen_saturation,
        'timestamp': timestamp
    }

def main():
    patient_ids = ['P001', 'P002', 'P003', 'P004', 'P005']  # Simulate 5 patients

    print("Starting patient data producer...")

    while True:
        for patient_id in patient_ids:
            data = generate_patient_data(patient_id)
            producer.send(topic, value=data)
            print(f"Sent data for {patient_id}: {data}")
            time.sleep(1)  # Send data every second per patient

        time.sleep(5)  # Wait 5 seconds before next cycle

if __name__ == "__main__":
    main()
