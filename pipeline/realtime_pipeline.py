import json
import time
from pipeline.extract.extraction import KafkaExtractor
from pipeline.transform.transformation import DataTransformer
from pipeline.load.loading import ClickHouseLoader
from typing import List, Dict, Any, Optional

class RealTimeETLPipeline:
    """Coordinates Extractor, Transformer, and Loader with micro-batching."""
    def __init__(self, extractor: KafkaExtractor, transformer: DataTransformer, loader: ClickHouseLoader, 
                 batch_size: int = 500, max_wait_seconds: float = 2.0):
        self.extractor = extractor
        self.transformer = transformer
        self.loader = loader
        
        # Micro-batch configurations
        self.batch_size = batch_size
        self.max_wait_seconds = max_wait_seconds
        
        # State tracking buffers
        self.batch_buffer: List[Dict[str, Any]] = []
        self.last_flush_time = time.time()

    def run(self):
        """Starts the infinite real-time ETL execution loop."""
        print("🚀 Real-Time ETL Pipeline Controller Running...")
        try:
            while True:
                # 1. EXTRACT
                raw_payload = self.extractor.extract_single_message()
                
                if raw_payload:
                    # 2. TRANSFORM
                    transformed_row = self.transformer.transform(raw_payload)
                    if transformed_row:
                        self.batch_buffer.append(transformed_row)

                # 3. LOAD (Evaluate triggers for micro-batch flushing)
                current_time = time.time()
                time_since_flush = current_time - self.last_flush_time
                
                if len(self.batch_buffer) >= self.batch_size or (time_since_flush >= self.max_wait_seconds and self.batch_buffer):
                    print(f"⚡ Flushing {len(self.batch_buffer)} records to ClickHouse...")
                    self.loader.load_batch(self.batch_buffer)
                    
                    # Reset buffers
                    self.batch_buffer.clear()
                    self.last_flush_time = current_time

        except KeyboardInterrupt:
            print("\n🛑 Pipeline gracefully interrupted.")
        finally:
            self.shutdown()

    def shutdown(self):
        print("🧹 Cleaning up and flushing remaining queues...")
        if self.batch_buffer:
            self.loader.load_batch(self.batch_buffer)
        self.extractor.close()
        print("🏁 ETL Pipeline completely shut down.")