import json
import time
import threading
from confluent_kafka import Consumer


class RealTimeETLPipeline:
    """
    Real-Time Streaming ETL Pipeline
    Kafka → Transform → ClickHouse
    """

    def __init__(self, extractor, transformer, loader):
        self.extractor = extractor
        self.transformer = transformer
        self.loader = loader
        self._stop_event = threading.Event()

    def run(self):
        print("🚀 Starting Real-Time ETL Pipeline...")

        # Start background flush timer thread
        flush_thread = threading.Thread(target=self._flush_loop, daemon=True)
        flush_thread.start()

        # Initialize ClickHouse sink
        self.loader.open(None)

        # Connect Kafka consumer
        consumer = Consumer(self.extractor.config)
        consumer.subscribe(self.extractor.topics)
        print(f"📥 Connected and streaming from topics: {self.extractor.topics}")
        print("🛸 Pipeline running...")

        try:
            while not self._stop_event.is_set():
                msg = consumer.poll(timeout=0.5)

                if msg is None:
                    continue
                if msg.error():
                    print(f"Kafka Error: {msg.error()}")
                    continue

                try:
                    raw = json.loads(msg.value().decode('utf-8'))
                except Exception as e:
                    print(f"Error parsing message: {e}")
                    continue

                transformed = self.transformer.transform(raw)
                if transformed is None:
                    continue

                self.loader.map(transformed)

        except KeyboardInterrupt:
            pass
        finally:
            self._stop_event.set()
            print("🔄 Flushing remaining buffer to ClickHouse...")
            self.loader.close()
            consumer.close()
            print("✅ Pipeline shut down cleanly.")

    def _flush_loop(self):
        while not self._stop_event.is_set():
            time.sleep(self.loader.flush_interval_ms / 1000)
            self.loader.flush()