"""
producer.py — Service A (Validation Service)

Run: python producer.py        ← publish 1 payment
     python producer.py 5      ← publish 5 payments at once (for Experiment 1)
"""

import json
import sys
import uuid
from datetime import datetime, timezone

import pika

from setup_infra import get_connection, declare_topology, EXCHANGE, ROUTING_KEY


def build_payment(index=0):
    return {
        # ENVELOPE
        "message_id":     str(uuid.uuid4()),
        "timestamp_utc":  datetime.now(timezone.utc).isoformat(),
        "correlation_id": "bulk_ANZ_20250501_batch_0042",

        # PAYLOAD
        "payment_reference": f"PAY-ANZ-2025-{198432 + index:08d}",
        "amount_cents":      150_000,
        "currency":          "AUD",
        "debtor_bsb":        "012-345",
        "debtor_account":    "123456789",
        "creditor_bsb":      "033-001",
        "creditor_account":  "987654321",
        "validation_result": {
            "passed": True,
            "checks": ["customer_exists", "bsb_valid", "limit_ok"],
        },

        # CONTROL
        "retry_count": 0,
        "ttl_seconds": 86_400,
    }


count = int(sys.argv[1]) if len(sys.argv) > 1 else 1

connection = get_connection()
channel = connection.channel()

# FIX: declare topology here so producer works even before consumer has run
declare_topology(channel)

print("=" * 60)

for i in range(count):
    payment = build_payment(i)

    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key=ROUTING_KEY,
        body=json.dumps(payment),
        properties=pika.BasicProperties(
            delivery_mode=2,                # persistent — written to disk
            content_type="application/json",
            message_id=payment["message_id"],
            correlation_id=payment["correlation_id"],
            headers={"retry_count": 0},
        ),
    )

    print(f"[PRODUCER] [{i+1}/{count}] Published  →  {payment['payment_reference']}")
    print(f"           message_id : {payment['message_id']}")
    print(f"           amount     : ${payment['amount_cents']/100:,.2f} {payment['currency']}")

print()
print(f"[PRODUCER] {count} payment(s) now sitting in queue.")
print(f"[PRODUCER] Core banking can be offline — messages are safe.")
print("=" * 60)

connection.close()