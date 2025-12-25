import os
from dotenv import load_dotenv
from pymongo import MongoClient
from psycopg2.extras import Json
import psycopg2
import psycopg2.extras
import logging
from typing import Dict, Any, List
from bson import json_util

# Load environment variables
load_dotenv()

# Configuration
MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB = os.getenv("MONGO_DB")
PG_USER = os.getenv("PG_USER")
PG_PASSWORD = os.getenv("PG_PASSWORD")
PG_HOST = os.getenv("PG_HOST")
PG_PORT = int(os.getenv("PG_PORT", 5432))
PG_DATABASE = os.getenv("PG_DATABASE")

# Logger setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def info(msg):
    logger.info(msg)

def error(msg):
    logger.error(msg)

# MongoDB client
_mongo_client = None
_mongo_db = None

def get_mongo_client():
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI)
    return _mongo_client

def get_db():
    global _mongo_db
    if _mongo_db is None:
        _mongo_db = get_mongo_client()[MONGO_DB]
    return _mongo_db

# Supabase SQL client
_connection = None

def get_conn():
    global _connection
    if _connection is None or _connection.closed:
        _connection = psycopg2.connect(
            user=PG_USER,
            password=PG_PASSWORD,
            host=PG_HOST,
            port=PG_PORT,
            database=PG_DATABASE,
        )
    return _connection

def exec_sql(sql: str, params=None, retry_count=1):
    global _connection
    for attempt in range(retry_count + 1):
        conn = get_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        try:
            cur.execute(sql, params)
            try:
                rows = cur.fetchall()
            except psycopg2.ProgrammingError:
                rows = []
            conn.commit()
            return rows
        except psycopg2.OperationalError as e:
            error(f"SQL execution failed (attempt {attempt + 1}): {e}")
            _connection = None
            if attempt < retry_count:
                continue
            raise
        except Exception as e:
            error(f"SQL execution failed: {e}")
            try:
                conn.rollback()
            except psycopg2.InterfaceError:
                _connection = None
            raise

# Schema detection
def infer_postgres_type(value: Any) -> str:
    if value is None:
        return "text"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "numeric"
    if isinstance(value, str):
        return "text"
    if hasattr(value, "isoformat"):
        return "timestamptz"
    if isinstance(value, list):
        return "jsonb"
    return "jsonb"

def flatten_document(doc: Dict[str, Any], prefix: str = "") -> Dict[str, Any]:
    flat = {}
    for key, value in doc.items():
        new_key = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            flat.update(flatten_document(value, new_key))
        elif isinstance(value, list):
            # For lists, store as JSON
            flat[new_key] = value
        else:
            flat[new_key] = value
    return flat

def detect_schema(doc: Dict[str, Any]) -> Dict[str, str]:
    flat = flatten_document(doc)
    schema = {}
    used_keys = set()
    for key, value in flat.items():
        truncated_key = key[:63] if len(key) > 63 else key
        original_truncated = truncated_key
        counter = 1
        while truncated_key in used_keys:
            suffix = f"_{counter}"
            truncated_key = original_truncated[:63 - len(suffix)] + suffix
            counter += 1
        used_keys.add(truncated_key)
        schema[truncated_key] = infer_postgres_type(value)
    return schema

# Table management
PG_TYPE_MAP = {
    "text": "text",
    "int": "bigint",
    "float": "double precision",
    "bool": "boolean",
    "jsonb": "jsonb",
}

def _pg_quote(identifier: str) -> str:
    clean = identifier.replace('"', "").strip()
    return f'"{clean}"'

def table_exists(table: str) -> bool:
    sql = """
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = %s
        );
    """
    rows = exec_sql(sql, (table,))
    return bool(rows and rows[0]["exists"])

def create_table(table: str, schema: Dict[str, str]) -> None:
    cols = []
    cols.append('id uuid PRIMARY KEY DEFAULT gen_random_uuid()')
    cols.append('mongo_id text')
    cols.append('operation text')
    cols.append('timestamp timestamptz DEFAULT now()')
    for col, t in schema.items():
        pg_type = PG_TYPE_MAP.get(t, "text")
        cols.append(f'{_pg_quote(col)} {pg_type}')
    cols.append("raw_data jsonb")
    ddl = f'CREATE TABLE "{table}" (\n  ' + ",\n  ".join(cols) + "\n);"
    exec_sql(ddl)

def get_existing_columns(table: str) -> Dict[str, str]:
    sql = """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema='public'
          AND table_name=%s;
    """
    rows = exec_sql(sql, (table,))
    result = {}
    for row in rows:
        result[row["column_name"]] = row["data_type"]
    return result

def add_missing_columns(table: str, new_schema: Dict[str, str]) -> None:
    existing = get_existing_columns(table)
    for col, t in new_schema.items():
        if col not in existing:
            pg_type = PG_TYPE_MAP.get(t, "text")
            ddl = f'ALTER TABLE "{table}" ADD COLUMN {_pg_quote(col)} {pg_type};'
            exec_sql(ddl)

def ensure_table_schema(table: str, schema: Dict[str, str]) -> None:
    if not table_exists(table):
        create_table(table, schema)
    else:
        existing = get_existing_columns(table)
        for col, new_type in schema.items():
            if col not in existing:
                pg_type = PG_TYPE_MAP.get(new_type, "text")
                ddl = f'ALTER TABLE "{table}" ADD COLUMN {_pg_quote(col)} {pg_type};'
                exec_sql(ddl)
            elif existing[col] != PG_TYPE_MAP.get(new_type, "text"):
                # Type mismatch, alter to jsonb to be safe
                ddl = f'ALTER TABLE "{table}" ALTER COLUMN {_pg_quote(col)} TYPE jsonb USING to_jsonb({_pg_quote(col)});'
                exec_sql(ddl)

# Data conversion
def convert_mongo_types(value: Any) -> Any:
    """Recursively convert MongoDB/Python types into JSON-safe types."""
    from bson import ObjectId
    from datetime import datetime, date, time
    from decimal import Decimal

    # MongoDB ObjectId
    if isinstance(value, ObjectId):
        return str(value)

    # Datetime → ISO string
    if isinstance(value, datetime):
        return value.isoformat()

    # Date → ISO (YYYY-MM-DD)
    if isinstance(value, date):
        return value.isoformat()

    # Time → HH:MM:SS
    if isinstance(value, time):
        return value.isoformat()

    # Decimal / BSON Decimal128
    if isinstance(value, Decimal):
        return float(value)

    # Dict → recursive
    if isinstance(value, dict):
        return {k: convert_mongo_types(v) for k, v in value.items()}

    # List → recursive
    if isinstance(value, list):
        return [convert_mongo_types(v) for v in value]

    return value

# Inserter
def build_row(doc: Dict[str, Any], operation: str) -> Dict[str, Any]:
    safe_doc = convert_mongo_types(doc)
    mongo_id = safe_doc.get("_id")
    flat = flatten_document(safe_doc)
    # Truncate keys to match schema
    truncated_flat = {}
    used_keys = set()
    for key, value in flat.items():
        truncated_key = key[:63] if len(key) > 63 else key
        original_truncated = truncated_key
        counter = 1
        while truncated_key in used_keys:
            suffix = f"_{counter}"
            truncated_key = original_truncated[:63 - len(suffix)] + suffix
            counter += 1
        used_keys.add(truncated_key)
        truncated_flat[truncated_key] = value
    row = {
        "mongo_id": str(mongo_id) if mongo_id else None,
        "operation": operation,
        "raw_data": Json(safe_doc),
    }
    row.update(truncated_flat)
    return row

def insert_row(table: str, doc: Dict[str, Any], operation: str, schema: Dict[str, str]) -> None:
    row = build_row(doc, operation)
    columns = list(row.keys())
    cols_sql = ", ".join(_pg_quote(c) for c in columns)
    placeholders = ", ".join(["%s"] * len(columns))
    sql = f'INSERT INTO "{table}" ({cols_sql}) VALUES ({placeholders});'
    safe_values = []
    for col, val in row.items():
        if schema.get(col) == "jsonb":
            safe_values.append(Json(val))
            continue
        if isinstance(val, (dict, list)):
            safe_values.append(Json(val))
            continue
        safe_values.append(val)
    exec_sql(sql, safe_values)

def main():
    try:
        db = get_db()
        collections = db.list_collection_names()
        info(f"Found {len(collections)} collections in MongoDB: {collections}")

        for coll_name in collections:
            info(f"Processing collection: {coll_name}")
            collection = db[coll_name]

            # Get all documents
            documents = list(collection.find())
            info(f"Found {len(documents)} documents in {coll_name}")

            if not documents:
                continue

            # Initialize schema with first document
            if documents:
                initial_schema = detect_schema(documents[0])
                ensure_table_schema(coll_name, initial_schema)

            inserted_count = 0
            for doc in documents:
                mongo_id = str(doc.get('_id'))
                if not mongo_id:
                    error(f"Document in {coll_name} missing _id, skipping.")
                    continue

                # Ensure schema for this document
                schema = detect_schema(doc)
                ensure_table_schema(coll_name, schema)

                # Check if document already exists in Supabase
                sql = f'SELECT 1 FROM "{coll_name}" WHERE mongo_id = %s LIMIT 1'
                try:
                    rows = exec_sql(sql, (mongo_id,))
                    if rows:
                        # Document already exists, skip
                        continue
                except Exception as e:
                    error(f"Error checking existence for mongo_id {mongo_id} in {coll_name}: {e}")
                    continue

                # Insert the document
                try:
                    insert_row(coll_name, doc, 'insert', schema)
                    inserted_count += 1
                except Exception as e:
                    error(f"Error inserting document with mongo_id {mongo_id} into {coll_name}: {e}")

            info(f"Inserted {inserted_count} new documents into {coll_name}")

        info("Fix script completed successfully.")

    except Exception as e:
        error(f"Fix script failed: {e}")
        raise

if __name__ == "__main__":
    main()
