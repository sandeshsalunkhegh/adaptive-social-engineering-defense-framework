# src/event_bus/message_serializer.py
import json
from datetime import datetime, date

class CustomEncoder(json.JSONEncoder):
    """Custom JSON encoder to handle datetime objects."""
    def default(self, obj):
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        return json.JSONEncoder.default(self, obj)

def serialize_message(message: dict) -> bytes:
    """Serializes a dictionary message to bytes (JSON)."""
    return json.dumps(message, cls=CustomEncoder).encode('utf-8')

def deserialize_message(message_bytes: bytes) -> dict:
    """Deserializes bytes to a dictionary message (JSON)."""
    return json.loads(message_bytes.decode('utf-8'))
