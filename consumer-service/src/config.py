import os
from dotenv import load_dotenv

load_dotenv()

MESSAGE_QUEUE_HOST = os.getenv("MESSAGE_QUEUE_HOST", "localhost")
MESSAGE_QUEUE_PORT = int(os.getenv("MESSAGE_QUEUE_PORT", "5672"))
MESSAGE_QUEUE_USER = os.getenv("MESSAGE_QUEUE_USER", "guest")
MESSAGE_QUEUE_PASS = os.getenv("MESSAGE_QUEUE_PASS", "guest")
QUEUE_NAME = os.getenv("QUEUE_NAME", "data_ingest_queue")
DLQ_NAME = os.getenv("DLQ_NAME", "data_ingest_dlq")

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")
DB_NAME = os.getenv("DB_NAME", "processed_data")

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
RETRY_BASE_DELAY = float(os.getenv("RETRY_BASE_DELAY", "1.0"))

CONSUMER_API_HOST = os.getenv("CONSUMER_API_HOST", "0.0.0.0")
CONSUMER_API_PORT = int(os.getenv("CONSUMER_API_PORT", "8001"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
