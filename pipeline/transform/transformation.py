import math
import time
import hashlib
import re
from datetime import datetime
from typing import Dict, Any, Optional

# ── Constants derived from config.yaml ────────────────────────────────────────
VALID_PAYMENT_METHODS = {"credit_card", "cash", "store_credit"}
VALID_REGIONS         = {"north", "south", "east", "west"}
VALID_PRODUCT_IDS     = {1001, 1002, 1003, 1004, 1005}
VALID_PRODUCT_NAMES   = {"widget", "gadget", "doohickey", "thingamajig", "whatsit"}
VALID_STORE_IDS       = {1, 2, 3, 4, 5}

# Price outlier fence — config has lognormal(mu=6, sigma=0.5) for outliers
# Normal prices: lognormal(mu=3.5, sigma=0.75) → median ~$33, 99th pct ~$350
PRICE_MIN     = 0.01
PRICE_MAX     = 500.0    # anything above this is an outlier per config
QUANTITY_MIN  = 1
QUANTITY_MAX  = 10

# Column name aliases introduced by schema drift (rename_rate=0.15)
# Maps any drifted name back to the canonical field name
COLUMN_ALIASES: Dict[str, str] = {
    # id variants
    "transaction_id": "id", "record_id": "id", "txn_id": "id",
    # date variants
    "transaction_date": "date", "sale_date": "date", "order_date": "date",
    # store variants
    "store": "store_id", "shop_id": "store_id", "location_id": "store_id",
    # customer variants
    "customer": "customer_id", "client_id": "customer_id", "buyer_id": "customer_id",
    # product variants
    "product_id_num": "product_id", "item_id": "product_id", "sku": "product_id",
    "product": "product_name", "item_name": "product_name", "item": "product_name",
    # quantity variants
    "qty": "quantity", "units": "quantity", "count": "quantity",
    # price variants
    "price": "unit_price", "cost": "unit_price", "amount": "unit_price",
    # payment variants
    "payment": "payment_method", "pay_method": "payment_method",
    # region variants
    "area": "region", "zone": "region", "territory": "region",
}

# ── Helpers ───────────────────────────────────────────────────────────────────

def _safe_int(val: Any, default: int = -1) -> int:
    if val is None:
        return default
    if isinstance(val, float) and math.isnan(val):
        return default
    try:
        return int(float(str(val).strip()))
    except (ValueError, TypeError):
        return default


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    if isinstance(val, float) and math.isnan(val):
        return default
    try:
        return float(str(val).strip())
    except (ValueError, TypeError):
        return default


def _normalise_columns(row: Dict[str, Any]) -> Dict[str, Any]:
    """
    Resolve schema-drift column renames back to canonical names.
    Unknown extra columns (added by schema drift) are kept in raw form
    so they end up in all_attributes without polluting the typed schema.
    """
    normalised = {}
    for key, val in row.items():
        canonical = COLUMN_ALIASES.get(key.lower().strip(), key.lower().strip())
        # If two drift names map to the same canonical key, last one wins
        normalised[canonical] = val
    return normalised


def _clean_date(val: Any) -> str:
    """
    Parse and validate date strings. Falls back to '1970-01-01' for invalid
    dates (which config injects at rate 0.02 via invalid_date anomaly).
    """
    if val is None:
        return "1970-01-01"
    s = str(val).strip()
    # Try common formats the simulator might produce
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%Y%m%d", "%d-%m-%Y"):
        try:
            dt = datetime.strptime(s, fmt)
            # Reject future dates beyond 2030 as invalid
            if dt.year > 2030 or dt.year < 2000:
                return "1970-01-01"
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue
    return "1970-01-01"


def _clean_payment_method(val: Any) -> str:
    """
    Standardise payment method. Invalid categories (injected at rate 0.03)
    are coerced to 'unknown'.
    """
    if val is None:
        return "unknown"
    cleaned = str(val).lower().strip().replace(" ", "_").replace("-", "_")
    return cleaned if cleaned in VALID_PAYMENT_METHODS else "unknown"


def _clean_region(val: Any) -> str:
    if val is None:
        return "unknown"
    cleaned = str(val).lower().strip()
    return cleaned if cleaned in VALID_REGIONS else "unknown"


def _clean_product_name(val: Any) -> str:
    """
    Normalise product name. Invalid names (injected at rate 0.03) → 'unknown'.
    """
    if val is None:
        return "UNKNOWN"
    cleaned = str(val).strip().lower()
    # Title-case if valid, else UNKNOWN
    return cleaned.title() if cleaned in VALID_PRODUCT_NAMES else "UNKNOWN"


def _clean_product_id(val: Any) -> str:
    pid = _safe_int(val, default=-1)
    return str(pid) if pid in VALID_PRODUCT_IDS else "UNKNOWN"


def _clean_store_id(val: Any) -> int:
    sid = _safe_int(val, default=-1)
    return sid if sid in VALID_STORE_IDS else -1


def _is_outlier_price(price: float) -> bool:
    return price < PRICE_MIN or price > PRICE_MAX


def _clamp_price(price: float) -> tuple:
    """Returns (clamped_price, was_outlier)."""
    if price < PRICE_MIN:
        return PRICE_MIN, True
    if price > PRICE_MAX:
        return PRICE_MAX, True
    return price, False


def _clamp_quantity(qty: int) -> tuple:
    """Returns (clamped_qty, was_outlier)."""
    if qty < QUANTITY_MIN:
        return QUANTITY_MIN, True
    if qty > QUANTITY_MAX:
        return QUANTITY_MAX, True
    return qty, False


def _row_fingerprint(row: Dict[str, Any]) -> str:
    """
    SHA-256 fingerprint of the business key fields for duplicate detection.
    Config injects duplicates at prob=0.3, rate=0.02.
    """
    key = f"{row.get('id')}|{row.get('date')}|{row.get('store_id')}|{row.get('customer_id')}"
    return hashlib.sha256(key.encode()).hexdigest()[:16]


# ── Main Transformer ──────────────────────────────────────────────────────────

class DataTransformer:
    """
    Cleans and enriches raw Kafka messages before loading to ClickHouse.

    Handles all anomalies declared in config.yaml:
      - missing_values  (prob=1.0, rate=0.05) → safe defaults, is_imputed flag
      - duplicate_values (prob=0.3, rate=0.02) → fingerprint for dedup downstream
      - invalid_category (prob=0.2, rate=0.03) → coerced to 'unknown'
      - invalid_date    (prob=0.2, rate=0.02) → coerced to '1970-01-01'
      - outliers        (prob=0.2, rate=0.05) → clamped, flagged
      - schema_drift    (prob=0.3)            → column aliases resolved
    """

    def __init__(self):
        self._seen_fingerprints: set = set()

    def transform(self, row_dict: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        try:
            # ── 1. RESOLVE SCHEMA DRIFT ───────────────────────────────────────
            row = _normalise_columns(row_dict)

            # ── 2. CAPTURE ALL RAW ATTRIBUTES (including drift extras) ────────
            all_attributes = {str(k): str(v) for k, v in row.items()}

            # ── 3. PARSE & VALIDATE EACH FIELD ───────────────────────────────

            # ID — must be a positive integer
            raw_id = _safe_int(row.get("id"), default=-1)
            record_id = str(raw_id) if raw_id > 0 else "MISSING"
            id_imputed = raw_id <= 0

            # Date
            raw_date = row.get("date")
            clean_date = _clean_date(raw_date)
            date_imputed = clean_date == "1970-01-01" and raw_date is not None

            # Store ID
            raw_store = row.get("store_id")
            store_id = _clean_store_id(raw_store)
            store_imputed = store_id == -1

            # Customer ID
            raw_cust = row.get("customer_id")
            customer_id = _safe_int(raw_cust, default=-1)
            cust_imputed = customer_id < 1000 or customer_id > 9999
            if cust_imputed:
                customer_id = -1

            # Product
            raw_pid   = row.get("product_id")
            raw_pname = row.get("product_name") or row.get("product")
            product_id   = _clean_product_id(raw_pid)
            product_name = _clean_product_name(raw_pname)
            product_imputed = product_id == "UNKNOWN" or product_name == "UNKNOWN"

            # Quantity
            raw_qty = row.get("quantity")
            quantity_raw = _safe_int(raw_qty, default=-1)
            quantity, qty_clamped = _clamp_quantity(quantity_raw if quantity_raw > 0 else QUANTITY_MIN)
            qty_imputed = quantity_raw <= 0

            # Unit price
            raw_price = row.get("unit_price")
            price_raw = _safe_float(raw_price, default=0.0)
            unit_price, price_outlier = _clamp_price(price_raw if price_raw > 0 else PRICE_MIN)
            price_imputed = price_raw <= 0

            # Payment method
            payment_method = _clean_payment_method(row.get("payment_method"))
            payment_imputed = payment_method == "unknown"

            # Region
            region = _clean_region(row.get("region"))
            region_imputed = region == "unknown"

            # ── 4. DERIVED / ENRICHED FIELDS ─────────────────────────────────
            total_amount = round(quantity * unit_price, 2)

            # Revenue tier for easy dashboard segmentation
            if total_amount < 50:
                revenue_tier = "low"
            elif total_amount < 200:
                revenue_tier = "medium"
            else:
                revenue_tier = "high"

            # Day of week from cleaned date
            try:
                day_of_week = datetime.strptime(clean_date, "%Y-%m-%d").strftime("%A")
            except ValueError:
                day_of_week = "unknown"

            # ── 5. DATA QUALITY FLAGS ─────────────────────────────────────────
            imputed_fields = []
            if id_imputed:       imputed_fields.append("id")
            if date_imputed:     imputed_fields.append("date")
            if store_imputed:    imputed_fields.append("store_id")
            if cust_imputed:     imputed_fields.append("customer_id")
            if product_imputed:  imputed_fields.append("product")
            if qty_imputed:      imputed_fields.append("quantity")
            if price_imputed:    imputed_fields.append("unit_price")
            if payment_imputed:  imputed_fields.append("payment_method")
            if region_imputed:   imputed_fields.append("region")

            has_nulls      = len(imputed_fields) > 0
            has_outliers   = price_outlier or qty_clamped
            data_quality   = "clean" if not has_nulls and not has_outliers else (
                             "outlier" if has_outliers and not has_nulls else (
                             "imputed" if has_nulls and not has_outliers else "imputed+outlier"))

            # ── 6. DUPLICATE DETECTION ────────────────────────────────────────
            fingerprint    = _row_fingerprint({"id": record_id, "date": clean_date,
                                               "store_id": store_id, "customer_id": customer_id})
            is_duplicate   = fingerprint in self._seen_fingerprints
            self._seen_fingerprints.add(fingerprint)

            # ── 7. SHAPE FINAL OUTPUT ─────────────────────────────────────────
            return {
                # Core fields
                "id":               record_id,
                "date":             clean_date,
                "store_id":         store_id,
                "customer_id":      customer_id,
                "product_id":       product_id,
                "product_name":     product_name,
                "quantity":         quantity,
                "unit_price":       unit_price,
                "total_amount":     total_amount,
                "payment_method":   payment_method,
                "region":           region,
                "processed_at":     int(time.time() * 1000),

                # Enriched fields
                "revenue_tier":     revenue_tier,
                "day_of_week":      day_of_week,

                # Data quality metadata
                "data_quality":     data_quality,
                "is_duplicate":     int(is_duplicate),
                "has_outliers":     int(has_outliers),
                "imputed_fields":   ",".join(imputed_fields) if imputed_fields else "",

                # Raw snapshot for audit trail
                "all_attributes":   all_attributes,
            }

        except Exception as e:
            print(f"❌ Transformation failure: {e} | row: {row_dict}")
            return None