# SmartLock — Real-Time Bicycle Theft Detection System

A real-time IoT security pipeline that monitors a simulated smart bicycle lock,
detects theft and suspicious activity using rule-based detection, and sends
instant email alerts the moment an anomaly is detected.

## The Problem

Bicycles are stolen every day with no real-time way to know it's happening.
This system simulates what a smart lock would do — continuously sending
heartbeat signals that are monitored 24/7, with instant alerts on any
suspicious activity.

## How It Works

Lock Simulator (Python)
↓
Apache Kafka
↓
Detector (Python)
↓
Email Alert (Gmail)

1. The lock simulator sends a heartbeat signal every 5 seconds to Kafka
2. The detector consumes the stream in real time
3. Any theft or suspicious activity triggers an instant email alert

## Alert Types

| Event | Severity | Trigger |
|---|---|---|
| Lock forced open | CRITICAL | tamper_detected = True |
| Multiple unlock attempts | WARNING | unlock_attempts >= 3 |
| Signal lost | WARNING | heartbeat missing > 15s |

## Tech Stack

- Python
- Apache Kafka (via Docker)
- Gmail SMTP (email alerts)
- python-dotenv

## Setup

1. Clone the repository:
   git clone https://github.com/Pavannkumar/SmartLock-Theft-Detection.git
   cd SmartLock-Theft-Detection

2. Install dependencies:
   pip install -r requirements.txt

3. Start Kafka:
   docker compose up -d

4. Create a .env file:
   KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   EMAIL_SENDER=your_gmail@gmail.com
   EMAIL_PASSWORD=your_app_password
   EMAIL_RECEIVER=your_gmail@gmail.com

5. Run the detector:
   python detector.py

6. Run the simulator (new terminal):
   python simulator.py

## Get Gmail App Password

1. Go to https://myaccount.google.com/apppasswords
2. Create a new app password
3. Add it to your .env file

## Example Alert Email

Subject: SMARTLOCK ALERT — Theft Detected!

THEFT ALERT — BIKE-LOCK-001
Your bicycle lock has been forced open.

- Device ID       : BIKE-LOCK-001
- Status          : FORCED
- Tamper          : True
- Unlock Attempts : 7
- Battery         : 82%
- Signal          : -80 dBm

Take immediate action — your bicycle may have been stolen.