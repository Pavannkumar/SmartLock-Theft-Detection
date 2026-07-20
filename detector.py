import json
import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime
from kafka import KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

# Email configuration
EMAIL_SENDER   = os.getenv("EMAIL_SENDER")
EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD")
EMAIL_RECEIVER = os.getenv("EMAIL_RECEIVER")

TOPIC     = "smartlock_events"
DEVICE_ID = "BIKE-LOCK-001"


def send_email_alert(event_type, event):
    """Send an email alert when theft or suspicious activity is detected."""

    if event_type == "THEFT":
        subject = "🚨 SMARTLOCK ALERT — Theft Detected!"
        body = f"""
THEFT ALERT — BIKE-LOCK-001

Your bicycle lock has been forced open.

Details:
- Device ID    : {event['device_id']}
- Time         : {event['timestamp']}
- Status       : {event['status']}
- Tamper       : {event['tamper_detected']}
- Unlock Attempts : {event['unlock_attempts']}
- Battery      : {event['battery_level']}%
- Signal       : {event['signal_strength']} dBm

Take immediate action — your bicycle may have been stolen.
        """
    else:
        subject = "⚠️ SMARTLOCK ALERT — Suspicious Activity Detected!"
        body = f"""
SUSPICIOUS ACTIVITY ALERT — BIKE-LOCK-001

Multiple unlock attempts detected on your bicycle lock.

Details:
- Device ID    : {event['device_id']}
- Time         : {event['timestamp']}
- Status       : {event['status']}
- Unlock Attempts : {event['unlock_attempts']}
- Battery      : {event['battery_level']}%
- Signal       : {event['signal_strength']} dBm

Please check on your bicycle.
        """

    # Build email
    msg = MIMEMultipart()
    msg["From"]    = EMAIL_SENDER
    msg["To"]      = EMAIL_RECEIVER
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    # Send email via Gmail SMTP
    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
            server.login(EMAIL_SENDER, EMAIL_PASSWORD)
            server.sendmail(EMAIL_SENDER, EMAIL_RECEIVER, msg.as_string())
        print(f"📧 Email alert sent to {EMAIL_RECEIVER}")
    except Exception as e:
        print(f"❌ Failed to send email: {e}")


def detect():
    """Main detection loop — consumes from Kafka and detects anomalies."""

    print("=" * 60)
    print("   SmartLock Detector — Real-Time Monitoring")
    print("=" * 60)
    print(f"Monitoring device: {DEVICE_ID}")
    print("Waiting for events... Press Ctrl+C to stop.\n")

    # Kafka Consumer setup
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="smartlock-detector"
    )

    for message in consumer:
        event = message.value

        timestamp  = event.get("timestamp")
        event_type = event.get("event_type")
        status     = event.get("status")
        tamper     = event.get("tamper_detected")
        attempts   = event.get("unlock_attempts", 0)
        battery    = event.get("battery_level")

        # Log every event
        print(f"[{timestamp}] Status: {status} | Tamper: {tamper} | "
              f"Attempts: {attempts} | Battery: {battery}%")

        # Detection rules
        if event_type == "THEFT" or tamper:
            print(f"🚨 THEFT DETECTED — sending alert email!")
            send_email_alert("THEFT", event)

        elif event_type == "SUSPICIOUS" or attempts >= 3:
            print(f"⚠️  SUSPICIOUS ACTIVITY — sending alert email!")
            send_email_alert("SUSPICIOUS", event)

        elif event_type == "HEARTBEAT":
            print(f"✅ Normal heartbeat received.")

        print()


if __name__ == "__main__":
    detect()