"""
Kafka utility functions for producers and consumers.
Provides helper functions for Kafka operations.
"""

from confluent_kafka import Producer, Consumer, KafkaError, KafkaException
from typing import Callable, Optional, Dict, Any
import json
from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


def create_producer() -> Producer:
    """
    Create a Kafka producer with default configuration.
    
    Returns:
        Configured Kafka Producer
    """
    config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'client.id': 'lambda-fin-producer',
        'acks': 'all',
        'retries': 3,
    }
    
    producer = Producer(config)
    logger.info("Kafka producer created", extra={'bootstrap_servers': settings.kafka_bootstrap_servers})
    return producer


def create_consumer(group_id: str, topics: list[str], auto_offset_reset: str = 'earliest') -> Consumer:
    """
    Create a Kafka consumer with default configuration.
    
    Args:
        group_id: Consumer group ID
        topics: List of topics to subscribe to
        auto_offset_reset: Where to start reading ('earliest' or 'latest')
        
    Returns:
        Configured Kafka Consumer
    """
    config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': auto_offset_reset,
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 5000,
    }
    
    consumer = Consumer(config)
    consumer.subscribe(topics)
    logger.info("Kafka consumer created", extra={
        'group_id': group_id, 
        'topics': topics,
        'auto_offset_reset': auto_offset_reset
    })
    return consumer


def delivery_report(err: Optional[KafkaError], msg: Any) -> None:
    """
    Callback for producer delivery reports.
    
    Args:
        err: Error if delivery failed
        msg: Message that was delivered or failed
    """
    if err is not None:
        logger.error(f"Message delivery failed", extra={'error': str(err)})
    else:
        logger.debug(f"Message delivered", extra={
            'topic': msg.topic(),
            'partition': msg.partition(),
            'offset': msg.offset()
        })


def produce_message(producer: Producer, topic: str, key: str, value: Dict[str, Any]) -> None:
    """
    Produce a message to Kafka topic.
    
    Args:
        producer: Kafka Producer instance
        topic: Topic name
        key: Message key (e.g., ticker symbol)
        value: Message value as dictionary
    """
    try:
        producer.produce(
            topic=topic,
            key=key.encode('utf-8'),
            value=json.dumps(value).encode('utf-8'),
            callback=delivery_report
        )
        producer.poll(0)  # Trigger callbacks
    except Exception as e:
        logger.error(f"Failed to produce message", extra={
            'topic': topic,
            'key': key,
            'error': str(e)
        })


def consume_messages(
    consumer: Consumer,
    message_handler: Callable[[str, Dict[str, Any]], None],
    poll_timeout: float = 1.0
) -> None:
    """
    Consume messages from Kafka and process them with a handler.
    
    Args:
        consumer: Kafka Consumer instance
        message_handler: Function to handle each message (key, value)
        poll_timeout: Polling timeout in seconds
    """
    try:
        while True:
            msg = consumer.poll(timeout=poll_timeout)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(f"Reached end of partition")
                else:
                    logger.error(f"Consumer error", extra={'error': msg.error()})
                continue
            
            try:
                key = msg.key().decode('utf-8') if msg.key() else None
                value = json.loads(msg.value().decode('utf-8'))
                message_handler(key, value)
            except Exception as e:
                logger.error(f"Error processing message", extra={
                    'topic': msg.topic(),
                    'partition': msg.partition(),
                    'offset': msg.offset(),
                    'error': str(e)
                })
                
    except KeyboardInterrupt:
        logger.info("Consumer interrupted by user")
    finally:
        consumer.close()
        logger.info("Consumer closed")

