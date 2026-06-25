import json
import time
import math
from typing import Dict, Any, Optional

def safe_int(val: Any, default: int = -1) -> int:
    """Safely converts an unknown type/anomaly into an integer."""
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return default
    try:
        # Convert to float first to resolve string decimals like '8580.0'
        return int(float(str(val).strip()))
    except (ValueError, TypeError):
        return default

def safe_float(val: Any, default: float = 0.0) -> float:
    """Safely converts an unknown type/anomaly into a float."""
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return default
    try:
        return float(str(val).strip())
    except (ValueError, TypeError):
        return default


class DataTransformer:
    def __init__(self):
        pass

    def transform(self, raw_payload: str) -> Optional[Dict[str, Any]]:
        """
        Parses raw retail JSON strings defensively to handle schema drift,
        missing values, anomalies, and dynamically captures extra variables.
        """
        try:
            row_dict = json.loads(raw_payload)
            
            # 1. DYNAMICALLY CAPTURE DRIFTED/EXTRA COLUMNS
            dynamic_all_fields = {str(k): str(v) for k, v in row_dict.items()}

            # 2. DEFENSIVE PARSING USING SAFE HELPERS
            # This completely stops individual column anomalies from breaking the row stream!
            record_id = row_dict.get('id')
            
            store_id = safe_int(row_dict.get('store_id'), default=-1)
            customer_id = safe_int(row_dict.get('customer_id'), default=-1)
            quantity = safe_int(row_dict.get('quantity'), default=0)
            unit_price = safe_float(row_dict.get('unit_price'), default=0.0)

            # 3. REAL-TIME ENRICHMENT (TRANSFORMATION BUSINESS LOGIC)
            total_amount = round(quantity * unit_price, 2)

            # 4. SHAPE FINAL OUTPUT
            processed_row = {
                'id': str(record_id) if record_id is not None else "MISSING",
                'date': str(row_dict.get('date', '1970-01-01')),
                'store_id': store_id,
                'customer_id': customer_id,
                
                # Fields unpacked from WeightedChoiceMapping
                'product_id': str(row_dict.get('product_id', 'UNKNOWN')),
                'product_name': str(row_dict.get('product_name', 'UNKNOWN')),
                
                'quantity': quantity,
                'unit_price': unit_price,
                'total_amount': total_amount, 
                
                'payment_method': str(row_dict.get('payment_method', 'unknown')),
                'region': str(row_dict.get('region', 'unknown')),
                
                'processed_at': int(time.time() * 1000), 
                
                # The schema-drift insurance policy:
                'all_attributes': dynamic_all_fields 
            }
            return processed_row

        except Exception as e:
            # This will now only trigger if the JSON syntax itself is utterly broken
            print(f"❌ Structural transformation failure: {e}")
            return None