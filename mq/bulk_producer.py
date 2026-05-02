"""
bulk_producer.py — simulate a corporation sending a bulk payment file

Run:
  python bulk_producer.py         # sends 20 payments (default)
  python bulk_producer.py 50      # sends 50 payments
  python bulk_producer.py 20 ANZ  # 20 payments from ANZ
"""

import json
import sys
import uuid
from datetime import datetime, timezone

import pika

from setup_infra import get_connection, declare_topology, EXCHANGE, ROUTING_KEY

# ── Args ──────────────────────────────────────────────────────────────────────
count = int(sys.argv[1]) if len(sys.argv) > 1 else 20
corp  = sys.argv[2]      if len(sys.argv) > 2 else "ANZ"

batch_id  = f"bulk_{corp}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
corps_bsb = {"ANZ": "012-345", "CBA": "062-000", "NAB": "083-001", "WBC": "032-000"}
bsb       = corps_bsb.get(corp, "012-345")

# ── Connect ───────────────────────────────────────────────────────────────────
connection = get_connection()
channel    = connection.channel()
declare_topology(channel)

print(f"\n{'='*60}")
print(f"[BULK PRODUCER] Corporation : {corp}")
print(f"[BULK PRODUCER] Batch ID    : {batch_id}")
print(f"[BULK PRODUCER] Payments    : {count}")
print(f"{'='*60}")

for i in range(count):
    payment = {
        "message_id":        str(uuid.uuid4()),
        "timestamp_utc":     datetime.now(timezone.utc).isoformat(),
        "correlation_id":    batch_id,
        "sequence_in_batch": i + 1,          # ← NEW: order within the file
        "payment_reference": f"PAY-{corp}-{i+1:05d}",
        "amount_cents":      10_000 + (i * 100),   # varying amounts
        "currency":          "AUD",
        "debtor_bsb":        bsb,
        "debtor_account":    f"ACC{i+1:06d}",
        "creditor_bsb":      "033-001",
        "creditor_account":  "987654321",
        "validation_result": {"passed": True, "checks": ["customer_exists", "bsb_valid", "limit_ok"]},
        "retry_count":       0,
        "ttl_seconds":       86_400,
    }

    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key=ROUTING_KEY,
        body=json.dumps(payment),
        properties=pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
            message_id=payment["message_id"],
            correlation_id=batch_id,
            headers={"retry_count": 0},
        ),
    )
    print(f"[BULK PRODUCER] [{i+1:>3}/{count}] {payment['payment_reference']}  ${payment['amount_cents']/100:,.2f}")

print(f"\n[BULK PRODUCER] Done — {count} payments queued from {corp}")
print(f"[BULK PRODUCER] Batch: {batch_id}")
print(f"{'='*60}\n")

connection.close()