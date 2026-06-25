from confluent_kafka import Consumer
import json
import time
from typing import List, Dict, Any, Optional

class KafkaExtractor:
    """Handles connection to Kafka and extracts raw messages."""
    def __init__(self, bootstrap_servers: str, group_id: str, topics: List[str]):
        self.config = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': 'earliest'
        }
        self.consumer = Consumer(self.config)
        self.consumer.subscribe(topics)
        print(f"📥 Extractor subscribed to topics: {topics}")

    def extract_single_message(self, timeout: float = 0.5) -> Optional[str]:
        """Polls Kafka and extracts a raw string payload if available."""
        msg = self.consumer.poll(timeout=timeout)
        if msg is None or msg.error():
            return None
        return msg.value().decode('utf-8')

    def close(self):
        self.consumer.close()
