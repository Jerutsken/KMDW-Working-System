import asyncio
import json
import uuid
from datetime import datetime, timezone

from .config import settings


async def publish_sample():
    from aiokafka import AIOKafkaProducer

    event_id = f"DEV-{uuid.uuid4()}"
    payload = {
        "event_id": event_id,
        "flight_id": "AF023",
        "flight_date": datetime.now(timezone.utc).date().isoformat(),
        "status": "Delayed",
        "delay_minutes": 12,
        "update_time": datetime.now(timezone.utc).isoformat(),
    }
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
    )
    await producer.start()
    try:
        await producer.send_and_wait(
            settings.kafka_topic,
            json.dumps(payload).encode("utf-8"),
            key=event_id.encode("utf-8"),
        )
    finally:
        await producer.stop()
    print(f"Published sample event {event_id} to topic {settings.kafka_topic}.")


if __name__ == "__main__":
    asyncio.run(publish_sample())
