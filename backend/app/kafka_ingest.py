import asyncio
import json
import logging
import os
import re
from datetime import date, datetime, timezone

from .config import settings

logger = logging.getLogger(__name__)
INTEGER_PATTERN = re.compile(r"^[+-]?\d+$")
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _text_value(value):
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    return None


def _parse_date(value):
    text = _text_value(value)
    if not text or not DATE_PATTERN.fullmatch(text):
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _parse_timestamp(value):
    text = _text_value(value)
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parse_delay(value):
    text = _text_value(value)
    if not text or not INTEGER_PATTERN.fullmatch(text):
        return None
    try:
        parsed = int(text)
    except ValueError:
        return None
    return parsed if -(2**31) <= parsed < 2**31 else None


def parse_payload(payload):
    raw_payload = payload or b""
    try:
        document = json.loads(raw_payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        document = None

    fields = document if isinstance(document, dict) else {}
    return {
        "raw_payload": raw_payload,
        "event_id": _text_value(fields.get("event_id")),
        "flight_id": _text_value(fields.get("flight_id")),
        "flight_date": _parse_date(fields.get("flight_date")),
        "status": _text_value(fields.get("status")),
        "delay_minutes": _parse_delay(fields.get("delay_minutes")),
        "update_time": _parse_timestamp(fields.get("update_time")),
    }


async def persist_message(
    connection,
    topic,
    partition_id,
    offset_id,
    message_key,
    payload,
):
    fields = parse_payload(payload)
    async with connection.transaction():
        result = await connection.execute(
            """INSERT INTO bronze.kafka_messages (
                   topic, partition_id, offset_id, message_key, raw_payload,
                   event_id, flight_id, flight_date, status, delay_minutes, update_time
               ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
               ON CONFLICT (topic, partition_id, offset_id) DO NOTHING""",
            topic,
            partition_id,
            offset_id,
            message_key,
            fields["raw_payload"],
            fields["event_id"],
            fields["flight_id"],
            fields["flight_date"],
            fields["status"],
            fields["delay_minutes"],
            fields["update_time"],
        )
    return result == "INSERT 0 1"


async def consume_forever():
    import asyncpg
    from aiokafka import AIOKafkaConsumer

    if not settings.kafka_database_url:
        raise RuntimeError("KAFKA_DATABASE_URL or SUPABASE_DB_URL must be configured.")
    if not settings.kafka_topic:
        raise RuntimeError("KAFKA_TOPIC must be configured.")

    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group,
        enable_auto_commit=False,
        auto_offset_reset=settings.kafka_auto_offset_reset,
    )
    pool = await asyncpg.create_pool(
        settings.kafka_database_url,
        min_size=1,
        max_size=1,
    )
    started = False
    try:
        await consumer.start()
        started = True
        logger.info(
            "Consuming topic %s from %s",
            settings.kafka_topic,
            settings.kafka_bootstrap_servers,
        )
        async for message in consumer:
            async with pool.acquire() as connection:
                await persist_message(
                    connection,
                    message.topic,
                    message.partition,
                    message.offset,
                    message.key,
                    message.value,
                )
            await consumer.commit()
            logger.info(
                "Persisted Kafka message topic=%s partition=%s offset=%s",
                message.topic,
                message.partition,
                message.offset,
            )
    finally:
        try:
            if started:
                await consumer.stop()
        finally:
            await pool.close()


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(consume_forever())


if __name__ == "__main__":
    main()
