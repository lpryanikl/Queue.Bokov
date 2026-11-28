import json
import logging
import os
import threading
import time
from contextlib import suppress
from uuid import uuid4

import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("service-a")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"

jobs: dict[str, dict] = {}
jobs_lock = threading.Lock()
stop_consumer = threading.Event()

app = FastAPI(title="Job API")


class JobRequest(BaseModel):
    task: str = Field(min_length=1, max_length=1000)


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


def consume_results() -> None:
    while not stop_consumer.is_set():
        connection = None
        try:
            connection = connect_to_rabbitmq()
            channel = connection.channel()
            channel.queue_declare(queue=RESULTS_QUEUE, durable=True)
            channel.basic_qos(prefetch_count=10)

            def on_result(ch, method, properties, body):
                try:
                    event = json.loads(body)
                    job_id = event["id"]
                    result = event["result"]
                    completed_at = event["completedAt"]
                    if not all(isinstance(value, str) for value in (job_id, result, completed_at)):
                        raise ValueError("id, result and completedAt must be strings")
                    with jobs_lock:
                        job = jobs.get(job_id)
                        if job is not None and job["status"] != "DONE":
                            job["status"] = "DONE"
                            job["result"] = result
                            job["completedAt"] = completed_at
                    if job is None:
                        logger.warning("Received result for unknown job %s", job_id)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except (KeyError, TypeError, ValueError):
                    logger.exception("Invalid result message; rejecting it")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            channel.basic_consume(queue=RESULTS_QUEUE, on_message_callback=on_result)
            logger.info("Listening on queue %s", RESULTS_QUEUE)
            channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError):
            if not stop_consumer.is_set():
                logger.exception("RabbitMQ connection failed; retrying in 2 seconds")
                time.sleep(2)
        finally:
            if connection is not None and connection.is_open:
                with suppress(pika.exceptions.AMQPError):
                    connection.close()


@app.on_event("startup")
def start_result_consumer() -> None:
    threading.Thread(target=consume_results, name="results-consumer", daemon=True).start()


@app.on_event("shutdown")
def stop_result_consumer() -> None:
    stop_consumer.set()


@app.post("/jobs", status_code=202)
def create_job(request: JobRequest) -> dict:
    job_id = str(uuid4())
    with jobs_lock:
        jobs[job_id] = {"status": "ACCEPTED", "result": None, "completedAt": None}

    message = json.dumps(
        {"id": job_id, "task": request.task},
        ensure_ascii=False,
    ).encode("utf-8")

    try:
        connection = connect_to_rabbitmq()
        try:
            channel = connection.channel()
            channel.queue_declare(queue=TASKS_QUEUE, durable=True)
            channel.confirm_delivery()
            channel.basic_publish(
                exchange="",
                routing_key=TASKS_QUEUE,
                body=message,
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=pika.DeliveryMode.Persistent,
                ),
                mandatory=True,
            )
        finally:
            connection.close()
    except (pika.exceptions.AMQPError, OSError):
        with jobs_lock:
            jobs.pop(job_id, None)
        logger.exception("Could not publish job %s", job_id)
        raise HTTPException(status_code=503, detail="Queue is temporarily unavailable")

    logger.info("Accepted job %s", job_id)
    return {"id": job_id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str) -> dict:
    with jobs_lock:
        job = jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        response = {"id": job_id, "status": job["status"]}
        if job["status"] == "DONE":
            response["result"] = job["result"]
            response["completedAt"] = job["completedAt"]
        return response
