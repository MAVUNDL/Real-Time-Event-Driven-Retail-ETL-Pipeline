import clickhouse_connect
import json
import time
from typing import List, Dict, Any, Optional

class ClickHouseLoader:
    def __init__(self, host: str, port: int, user: str, password: str, table_name: str):
        self.client = clickhouse_connect.get_client(
            host=host, port=port, user=user, password=password
        )
        self.table_name = table_name
        self._create_table_if_not_exists()

    def _create_table_if_not_exists(self):
        """Creates the retail schema designed for real-time analytics and drift."""
        self.client.command(f'''
        CREATE TABLE IF NOT EXISTS {self.table_name} (
            id String,
            date String,
            store_id Int32,
            customer_id Int32,
            product_id String,
            product_name String,
            quantity Int32,
            unit_price Float64,
            total_amount Float64,
            payment_method String,
            region String,
            processed_at DateTime64(3),
            
            -- ClickHouse Map safely stores all keys, capturing any schema drift columns!
            all_attributes Map(String, String)
        ) ENGINE = MergeTree()
        ORDER BY (region, store_id, processed_at)
        ''')
        print(f"🏛️ ClickHouse Table '{self.table_name}' synchronized with Retail config.")

    def load_batch(self, batch: List[Dict[str, Any]]):
        """Executes a bulk insert of records into ClickHouse."""
        if not batch:
            return
            
        # Extract column names from the first record
        column_names = list(batch[0].keys())
        
        # Transform list of dictionaries into a list of value tuples/lists
        data = [[row[col] for col in column_names] for row in batch]
        
        # Pass both column names and the matrix values to ClickHouse
        self.client.insert(
            table=self.table_name, 
            data=data, 
            column_names=column_names
        )