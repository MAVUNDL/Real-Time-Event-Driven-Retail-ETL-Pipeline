import time
import threading
from typing import List, Dict, Any
import clickhouse_connect


class ClickHouseSink:
    def __init__(self, host: str, port: int, user: str, password: str, table_name: str,
                 batch_size: int = 1000, flush_interval_ms: int = 5000):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.table_name = table_name
        self.batch_size = batch_size
        self.flush_interval_ms = flush_interval_ms

        self.buffer: List[Dict[str, Any]] = []
        self.last_flush_time = time.time() * 1000
        self._lock = threading.Lock()

    def open(self, context):
        self.client = clickhouse_connect.get_client(
            host=self.host, port=self.port, user=self.user, password=self.password
        )
        self._create_table_if_not_exists()

    def _create_table_if_not_exists(self):
        self.client.command(f'''
        CREATE TABLE IF NOT EXISTS {self.table_name} (
            id               String,
            date             String,
            store_id         Int32,
            customer_id      Int32,
            product_id       String,
            product_name     String,
            quantity         Int32,
            unit_price       Float64,
            total_amount     Float64,
            payment_method   String,
            region           String,
            processed_at     DateTime64(3),
            revenue_tier     String,
            day_of_week      String,
            data_quality     String,
            is_duplicate     UInt8,
            has_outliers     UInt8,
            imputed_fields   String,
            all_attributes   Map(String, String)
        ) ENGINE = MergeTree()
        ORDER BY (region, store_id, processed_at)
        ''')
        print(f"🏛️ ClickHouse Table '{self.table_name}' synchronized.")

    def map(self, value: Dict[str, Any]):
        with self._lock:
            self.buffer.append(value)
            current_time_ms = time.time() * 1000
            if len(self.buffer) >= self.batch_size or \
               (current_time_ms - self.last_flush_time) >= self.flush_interval_ms:
                self._flush_unsafe()
        return value

    def flush(self):
        with self._lock:
            self._flush_unsafe()

    def _flush_unsafe(self):
        if not self.buffer:
            return
        try:
            column_names = list(self.buffer[0].keys())
            data = [[row[col] for col in column_names] for row in self.buffer]
            self.client.insert(table=self.table_name, data=data, column_names=column_names)
            count = len(self.buffer)
            self.buffer.clear()
            self.last_flush_time = time.time() * 1000
            print(f"✅ Flushed {count} rows to ClickHouse.")
        except Exception as e:
            print(f"❌ Failed pushing batch to ClickHouse: {e}")

    def close(self):
        self.flush()
        if hasattr(self, 'client'):
            self.client.close()