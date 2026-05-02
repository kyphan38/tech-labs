"""
consumer.py — Service B (Core Banking Gateway)

Run:
  python consumer.py                     # instance with default name
  python consumer.py --name B1           # named instance
  python consumer.py --name B1 --slow    # simulate slow core banking (3s per payment)
  python consumer.py --name B1 fail      # NACK everything → DLQ
"""

import json
import sys
import time

from setup_infra import get_connection, declare_topology, QUEUE

# ── Parse args ────────────────────────────────────────────────────────────────
args = sys.argv[1:]
name         = next((args[i+1] for i, a in enumerate(args) if a == "--name" and i+1 < len(args)), "B-default")
FORCE_FAIL   = "fail"  in args
SLOW_MODE    = "--slow" in args
PROCESS_TIME = 3.0 if SLOW_MODE else 0.5   # seconds per payment

processed_message_ids = set()


def handle_payment(ch, method, properties, body):
    payment     = json.loads(body)
    message_id  = payment["message_id"]
    retry_count = (properties.headers or {}).get("retry_count", 0)

    print(f"\n[{name}] Received  {payment['payment_reference']}  (msg #{method.delivery_tag})")

    # ── Idempotency check ─────────────────────────────────────────────────────
    if message_id in processed_message_ids:
        print(f"[{name}] DUPLICATE — skipping {message_id[:8]}...")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    # ── Simulate core banking ─────────────────────────────────────────────────
    mode_label = "SLOW " if SLOW_MODE else ""
    print(f"[{name}] {mode_label}Processing ${payment['amount_cents']/100:,.0f} {payment['currency']}...")
    time.sleep(PROCESS_TIME)

    if FORCE_FAIL:
        print(f"[{name}] NACK → DLQ")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    # ── Success ───────────────────────────────────────────────────────────────
    processed_message_ids.add(message_id)
    ch.basic_ack(delivery_tag=method.delivery_tag)
    print(f"[{name}] ACK  — total processed: {len(processed_message_ids)}")


# ── Connect & consume ─────────────────────────────────────────────────────────
connection = get_connection()
channel    = connection.channel()
declare_topology(channel)
channel.basic_qos(prefetch_count=1)

channel.basic_consume(queue=QUEUE, on_message_callback=handle_payment, auto_ack=False)

mode_str = " [FAIL MODE]" if FORCE_FAIL else (" [SLOW MODE]" if SLOW_MODE else "")
print(f"[{name}] Online{mode_str} — waiting for payments (Ctrl+C to stop)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    channel.stop_consuming()

connection.close()