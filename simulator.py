import json
import time
import random
import os
from datetime import datetime
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# Kafka Producer setup
producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "smartlock_events"
DEVICE_ID = "BIKE-LOCK-001"

def generate_normal_event():
    """Generate a normal heartbeat signal from the lock."""
    return {
        "device_id": DEVICE_ID,
        "timestamp": datetime.utcnow().isoformat(),
        "status": "LOCKED",
        "tamper_detected": False,
        "unlock_attempts": 0,
        "battery_level": random.randint(80, 100),
        "signal_strength": random.randint(-70, -50),
        "event_type": "HEARTBEAT"
    }

def generate_suspicious_event():
    """Generate a suspicious activity event — multiple unlock attempts."""
    return {
        "device_id": DEVICE_ID,
        "timestamp": datetime.utcnow().isoformat(),
        "status": "LOCKED",
        "tamper_detected": False,
        "unlock_attempts": random.randint(3, 7),
        "battery_level": random.randint(80, 100),
        "signal_strength": random.randint(-70, -50),
        "event_type": "SUSPICIOUS"
    }

def generate_theft_event():
    """Generate a theft event — lock forced open."""
    return {
        "device_id": DEVICE_ID,
        "timestamp": datetime.utcnow().isoformat(),
        "status": "FORCED",
        "tamper_detected": True,
        "unlock_attempts": random.randint(5, 10),
        "battery_level": random.randint(70, 90),
        "signal_strength": random.randint(-80, -60),
        "event_type": "THEFT"
    }

def simulate():
    """Main simulation loop."""
    print("=" * 60)
    print("   SmartLock Simulator — BIKE-LOCK-001")
    print("=" * 60)
    print("Sending heartbeat signals to Kafka...")
    print("Press Ctrl+C to stop.\n")

    cycle = 0

    while True:
        cycle += 1

        # Every 20 cycles inject a suspicious event
        # Every 40 cycles inject a theft event
        # Otherwise send normal heartbeat
        if cycle % 40 == 0:
            event = generate_theft_event()
            print(f"🚨 THEFT EVENT injected: {event['timestamp']}")
        elif cycle % 20 == 0:
            event = generate_suspicious_event()
            print(f"⚠️  SUSPICIOUS EVENT injected: {event['timestamp']}")
        else:
            event = generate_normal_event()
            print(f"✅ Heartbeat sent: {event['timestamp']}")

        # Send to Kafka
        producer.send(TOPIC, event)
        producer.flush()

        # Wait 5 seconds between signals
        time.sleep(5)

if __name__ == "__main__":
    simulate()