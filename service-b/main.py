import json
import logging
import os
import time
from datetime import datetime, timezone
from time import sleep

import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("service-b")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"

# This cache covers redelivery while the worker is running. The work itself is
# deterministic and side-effect-free, so a restart can safely process it again.
completed_jobs: dict[str, dict] = {}


def connect_to_rabbitmq() -> pika.BlockingConnection:
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            heartbeat=30,
            blocked_connection_timeout=10,
            connection_attempts=5,
            retry_delay=1,
        )
    )


def process_message(channel, method, properties, body) -> None:
    try:
        job = json.loads(body)
        job_id = job["id"]
        task = job["task"]
        if not isinstance(job_id, str) or not isinstance(task, str):
            raise ValueError("id and task must be strings")

        if job_id in completed_jobs:
            logger.info("Duplicate job %s; re-publishing its result", job_id)
            event = completed_jobs[job_id]
        else:
            logger.info("Started job %s: %s", job_id, task)
            sleep(2.5)
            event = {
                "id": job_id,
                "result": f"Задача обработана: {task}",
                "completedAt": datetime.now(timezone.utc).isoformat(),
            }

        result_channel = channel.connection.channel()
        try:
            result_channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
            result_channel.confirm_delivery()
            result_channel.basic_publish(
                exchange="",
                routing_key=RESULTS_QUEUE,
                body=json.dumps(event, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=pika.DeliveryMode.Persistent,
                ),
                mandatory=True,
            )
        finally:
            result_channel.close()

        completed_jobs[job_id] = event
        channel.basic_ack(delivery_tag=method.delivery_tag)
        logger.info("Completed job %s", job_id)
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        logger.exception("Invalid task message; rejecting it")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    except pika.exceptions.AMQPError:
        logger.exception("Could not publish result; task will be retried")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def run_worker() -> None:
    while True:
        connection = None
        try:
            connection = connect_to_rabbitmq()
            channel = connection.channel()
            channel.queue_declare(queue=TASKS_QUEUE, durable=True)
            channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=TASKS_QUEUE, on_message_callback=process_message)
            logger.info("Listening on queue %s", TASKS_QUEUE)
            channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError):
            logger.exception("RabbitMQ connection failed; retrying in 2 seconds")
            time.sleep(2)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except pika.exceptions.AMQPError:
                    logger.exception("Could not close RabbitMQ connection")


if __name__ == "__main__":
    run_worker()
