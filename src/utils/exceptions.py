# src/utils/exceptions.py

class DeepfakeDetectionError(Exception):
    """Base exception for all custom errors in the Deepfake Detection system."""
    def __init__(self, message: str = "An unknown error occurred in the Deepfake Detection system.", details: dict = None):
        self.message = message
        self.details = details if details is not None else {}
        super().__init__(self.message)

class IngestionError(DeepfakeDetectionError):
    """Raised when an error occurs during data ingestion."""
    def __init__(self, message="Failed to ingest data.", original_exception: Exception = None, source_type: str = None):
        details = {"source_type": source_type, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class PreprocessingError(DeepfakeDetectionError):
    """Raised when an error occurs during data preprocessing."""
    def __init__(self, message="Failed to preprocess data.", original_exception: Exception = None):
        details = {"original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class MediaProcessingError(DeepfakeDetectionError):
    """Raised when an error occurs while loading or transforming media."""
    def __init__(self, message="Failed to process media.", original_exception: Exception = None):
        details = {"original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class AnomalyDetectionError(DeepfakeDetectionError):
    """Raised when an error occurs during anomaly detection."""
    def __init__(self, message="Anomaly detection failed.", anomaly_type: str = None, original_exception: Exception = None):
        details = {"anomaly_type": anomaly_type, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class ContentAnalysisError(DeepfakeDetectionError):
    """Raised when an error occurs during content analysis (sentiment, intent, LLM)."""
    def __init__(self, message="Content analysis failed.", analyzer: str = None, original_exception: Exception = None):
        details = {"analyzer": analyzer, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class DeepfakeAuthenticationError(DeepfakeDetectionError):
    """Raised when an error occurs during deepfake authentication."""
    def __init__(self, message="Deepfake authentication failed.", authenticator_type: str = None, original_exception: Exception = None):
        details = {"authenticator_type": authenticator_type, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class DatabaseError(DeepfakeDetectionError):
    """Raised when a database operation fails."""
    def __init__(self, message="Database operation failed.", operation: str = None, original_exception: Exception = None):
        details = {"operation": operation, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class EventBusError(DeepfakeDetectionError):
    """Raised when an event bus operation fails."""
    def __init__(self, message="Event bus operation failed.", bus_type: str = None, original_exception: Exception = None):
        details = {"bus_type": bus_type, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class ModelLoadingError(DeepfakeDetectionError):
    """Raised when a machine learning model fails to load."""
    def __init__(self, message="Failed to load ML model.", model_path: str = None, original_exception: Exception = None):
        details = {"model_path": model_path, "original_exception": str(original_exception)} if original_exception else {}
        super().__init__(message, details)

class CircuitBreakerOpenError(DeepfakeDetectionError):
    """Raised when the circuit breaker is open, preventing a function call."""
    def __init__(self, message="Circuit breaker is open. Function call prevented.", service_name: str = None):
        details = {"service_name": service_name} if service_name else {}
        super().__init__(message, details)
