import os
from dotenv import load_dotenv

load_dotenv()

MESSAGE_QUEUE_HOST = os.getenv("MESSAGE_QUEUE_HOST", "localhost")
MESSAGE_QUEUE_PORT = int(os.getenv("MESSAGE_QUEUE_PORT", "5672"))
MESSAGE_QUEUE_USER = os.getenv("MESSAGE_QUEUE_USER", "guest")
MESSAGE_QUEUE_PASS = os.getenv("MESSAGE_QUEUE_PASS", "guest")
QUEUE_NAME = os.getenv("QUEUE_NAME", "data_ingest_queue")
DLQ_NAME = os.getenv("DLQ_NAME", "data_ingest_dlq")
APP_HOST = os.getenv("APP_HOST", "0.0.0.0")
APP_PORT = int(os.getenv("APP_PORT", "8000"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
