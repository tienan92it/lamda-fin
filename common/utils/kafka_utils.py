"""
Kafka utility functions for producers and consumers.
Provides helper functions for Kafka operations.
"""

from confluent_kafka import Producer, Consumer, KafkaError, KafkaException
from typing import Callable, Optional, Dict, Any
import json
import time
from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


def create_producer(max_retries: int = 5, retry_delay: int = 5) -> Producer:
    """
    Create a Kafka producer with default configuration.
    Includes retry logic for connection issues.
    
    Args:
        max_retries: Maximum number of connection attempts
        retry_delay: Delay between retries in seconds
    
    Returns:
        Configured Kafka Producer
    
    Raises:
        KafkaException: If unable to connect after max_retries
    """
    config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'client.id': 'lambda-fin-producer',
        'acks': 'all',
        
        # Retry and reliability settings
        'retries': 2147483647,  # Unlimited retries (will retry until delivery.timeout.ms)
        'delivery.timeout.ms': 300000,  # 5 minutes to deliver a message
        'request.timeout.ms': 30000,  # 30 seconds per request
        
        # Connection resilience (auto-reconnect on network interruption)
        'reconnect.backoff.ms': 100,  # Start with 100ms backoff
        'reconnect.backoff.max.ms': 10000,  # Max 10 seconds between reconnect attempts
        'socket.timeout.ms': 60000,  # 60 seconds socket timeout
        'socket.keepalive.enable': True,  # Enable TCP keepalive
        
        # Message buffering during outages
        'queue.buffering.max.messages': 100000,  # Buffer up to 100k messages
        'queue.buffering.max.ms': 1000,  # Batch messages for 1 second
        'queue.buffering.max.kbytes': 1048576,  # 1GB buffer size
        
        # Metadata refresh
        'metadata.max.age.ms': 180000,  # Refresh metadata every 3 minutes
        'api.version.request.timeout.ms': 10000,
        
        # Enable idempotent producer to prevent duplicates on retry
        'enable.idempotence': True,
    }
    
    for attempt in range(1, max_retries + 1):
        try:
            producer = Producer(config)
            # Test connection by requesting metadata
            metadata = producer.list_topics(timeout=10)
            logger.info("Kafka producer created successfully", extra={
                'bootstrap_servers': settings.kafka_bootstrap_servers,
                'attempt': attempt,
                'brokers': len(metadata.brokers)
            })
            return producer
        except Exception as e:
            logger.warning(f"Failed to connect to Kafka (attempt {attempt}/{max_retries})", extra={
                'bootstrap_servers': settings.kafka_bootstrap_servers,
                'error': str(e)
            })
            if attempt < max_retries:
                logger.info(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                logger.error("Max retries reached. Unable to connect to Kafka", extra={
                    'bootstrap_servers': settings.kafka_bootstrap_servers
                })
                raise KafkaException(f"Failed to connect to Kafka after {max_retries} attempts: {str(e)}")


def create_consumer(group_id: str, topics: list[str], auto_offset_reset: str = 'earliest', 
                   max_retries: int = 5, retry_delay: int = 5) -> Consumer:
    """
    Create a Kafka consumer with default configuration.
    Includes retry logic for connection issues.
    
    Args:
        group_id: Consumer group ID
        topics: List of topics to subscribe to
        auto_offset_reset: Where to start reading ('earliest' or 'latest')
        max_retries: Maximum number of connection attempts
        retry_delay: Delay between retries in seconds
        
    Returns:
        Configured Kafka Consumer
    
    Raises:
        KafkaException: If unable to connect after max_retries
    """
    config = {
        'bootstrap.servers': settings.kafka_bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': auto_offset_reset,
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 5000,
        
        # Connection resilience (auto-reconnect on network interruption)
        'reconnect.backoff.ms': 100,  # Start with 100ms backoff
        'reconnect.backoff.max.ms': 10000,  # Max 10 seconds between reconnect attempts
        'socket.timeout.ms': 60000,  # 60 seconds socket timeout
        'socket.keepalive.enable': True,  # Enable TCP keepalive
        
        # Session and heartbeat settings
        'session.timeout.ms': 45000,  # 45 seconds session timeout
        'heartbeat.interval.ms': 3000,  # Heartbeat every 3 seconds
        'max.poll.interval.ms': 300000,  # 5 minutes max between polls
        
        # Metadata settings
        'api.version.request.timeout.ms': 10000,
        'metadata.max.age.ms': 180000,  # Refresh metadata every 3 minutes
        
        # Fetch settings
        'fetch.wait.max.ms': 500,  # Max wait time for fetch
        'fetch.error.backoff.ms': 500,  # Backoff on fetch errors
    }
    
    for attempt in range(1, max_retries + 1):
        try:
            consumer = Consumer(config)
            consumer.subscribe(topics)
            # Test connection by getting metadata
            metadata = consumer.list_topics(timeout=10)
            logger.info("Kafka consumer created successfully", extra={
                'group_id': group_id, 
                'topics': topics,
                'auto_offset_reset': auto_offset_reset,
                'attempt': attempt,
                'brokers': len(metadata.brokers)
            })
            return consumer
        except Exception as e:
            logger.warning(f"Failed to connect to Kafka (attempt {attempt}/{max_retries})", extra={
                'bootstrap_servers': settings.kafka_bootstrap_servers,
                'group_id': group_id,
                'error': str(e)
            })
            if attempt < max_retries:
                logger.info(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                logger.error("Max retries reached. Unable to connect to Kafka", extra={
                    'bootstrap_servers': settings.kafka_bootstrap_servers,
                    'group_id': group_id
                })
                raise KafkaException(f"Failed to connect to Kafka after {max_retries} attempts: {str(e)}")


def delivery_report(err: Optional[KafkaError], msg: Any) -> None:
    """
    Callback for producer delivery reports.
    
    Args:
        err: Error if delivery failed
        msg: Message that was delivered or failed
    """
    if err is not None:
        logger.error("Message delivery failed", extra={
            'error': str(err),
            'error_code': err.code() if hasattr(err, 'code') else None
        })
    else:
        logger.debug("Message delivered", extra={
            'topic': msg.topic(),
            'partition': msg.partition(),
            'offset': msg.offset()
        })


def flush_producer(producer: Producer, timeout: float = 10.0) -> int:
    """
    Flush producer queue and return number of messages still in queue.
    Use this periodically in long-running producers.
    
    Args:
        producer: Kafka Producer instance
        timeout: Flush timeout in seconds
        
    Returns:
        Number of messages still in queue (0 = all delivered)
    """
    remaining = producer.flush(timeout)
    if remaining > 0:
        logger.warning("Producer flush incomplete", extra={
            'remaining_messages': remaining,
            'timeout': timeout
        })
    return remaining


def check_producer_health(producer: Producer, timeout: float = 5.0) -> bool:
    """
    Check if producer can connect to Kafka brokers.
    Useful for health checks in long-running streams.
    
    Args:
        producer: Kafka Producer instance
        timeout: Metadata request timeout
        
    Returns:
        True if healthy, False otherwise
    """
    try:
        metadata = producer.list_topics(timeout=timeout)
        return len(metadata.brokers) > 0
    except Exception as e:
        logger.warning("Producer health check failed", extra={'error': str(e)})
        return False


def produce_message(producer: Producer, topic: str, key: str, value: Dict[str, Any], 
                    max_retries: int = 3) -> bool:
    """
    Produce a message to Kafka topic with retry logic for buffer full conditions.
    
    Args:
        producer: Kafka Producer instance
        topic: Topic name
        key: Message key (e.g., ticker symbol)
        value: Message value as dictionary
        max_retries: Max retries if buffer is full
        
    Returns:
        True if message was queued successfully, False otherwise
    """
    message_bytes = json.dumps(value).encode('utf-8')
    key_bytes = key.encode('utf-8') if key else None
    
    for attempt in range(max_retries):
        try:
            producer.produce(
                topic=topic,
                key=key_bytes,
                value=message_bytes,
                callback=delivery_report
            )
            producer.poll(0)  # Trigger callbacks
            return True
        except BufferError:
            # Queue is full - wait for some messages to be delivered
            logger.warning("Producer queue full, flushing...", extra={
                'topic': topic,
                'attempt': attempt + 1,
                'max_retries': max_retries
            })
            producer.poll(1.0)  # Wait up to 1 second for deliveries
            if attempt == max_retries - 1:
                logger.error("Producer queue still full after retries", extra={
                    'topic': topic,
                    'key': key
                })
                return False
        except Exception as e:
            logger.error("Failed to produce message", extra={
                'topic': topic,
                'key': key,
                'error': str(e),
                'error_type': type(e).__name__
            })
            return False
    
    return False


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

