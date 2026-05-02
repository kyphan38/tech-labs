"""
setup_infra.py — shared broker topology

FIX: DLQ binding now uses "validated" (the original routing key),
     not "payments.validated". When RabbitMQ dead-letters a message
     it re-publishes using the ORIGINAL routing key — so the binding
     must match that, not the queue name.
"""

import pika

RABBITMQ_HOST = "localhost"
RABBITMQ_PORT = 5672
RABBITMQ_USER = "devops"
RABBITMQ_PASS = "secret123"

EXCHANGE    = "payments"
QUEUE       = "payments.validated"
ROUTING_KEY = "validated"          # ← original routing key used when publishing

DLQ_EXCHANGE    = "payments.dlq"
DLQ_QUEUE       = "payments.dead_letter"
DLQ_ROUTING_KEY = "validated"      # ← MUST match original, not the queue name


def get_connection():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    return pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT,
                                  credentials=credentials)
    )


def declare_topology(channel):
    # Main exchange
    channel.exchange_declare(
        exchange=EXCHANGE, exchange_type="direct", durable=True
    )

    # Main queue — with pointer to DLQ exchange on failure
    channel.queue_declare(
        queue=QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange":    DLQ_EXCHANGE,
            "x-dead-letter-routing-key": DLQ_ROUTING_KEY,  # explicit, no ambiguity
            "x-message-ttl":             86_400_000,
        },
    )
    channel.queue_bind(queue=QUEUE, exchange=EXCHANGE, routing_key=ROUTING_KEY)

    # DLQ exchange + queue
    channel.exchange_declare(
        exchange=DLQ_EXCHANGE, exchange_type="direct", durable=True
    )
    channel.queue_declare(queue=DLQ_QUEUE, durable=True)

    # FIX: bind with DLQ_ROUTING_KEY ("validated"), not the queue name
    channel.queue_bind(
        queue=DLQ_QUEUE,
        exchange=DLQ_EXCHANGE,
        routing_key=DLQ_ROUTING_KEY,   # ← was "payments.validated", now "validated"
    )