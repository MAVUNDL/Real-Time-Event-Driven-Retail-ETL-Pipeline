import json
from typing import List


class KafkaExtractor:
    """
    Handles Kafka connection config and topic subscription.
    Actual polling is done by RealTimeETLPipeline to avoid
    PyFlink operator wrappers (incompatible with Windows).
    """
    def __init__(self, bootstrap_servers: str, group_id: str, topics: List[str]):
        self.config = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': 'earliest'
        }
        self.topics = topics