# src/utils/decorators.py
import time
from functools import wraps
import asyncio
from src.utils.logger import get_logger
from src.utils.exceptions import CircuitBreakerOpenError # Import custom exception

logger = get_logger(__name__)

def async_retry(attempts=3, delay_seconds=1, backoff_factor=2, exceptions=(Exception,)):
    """
    An asynchronous decorator for retrying an async function call if it raises specified exceptions.

    Args:
        attempts (int): Number of times to retry.
        delay_seconds (int): Initial delay between retries in seconds.
        backoff_factor (int): Factor by which the delay increases after each retry.
        exceptions (tuple): A tuple of exception types to catch and retry on.
    """
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            _attempts = attempts
            _delay = delay_seconds
            while _attempts > 0:
                try:
                    return await func(*args, **kwargs)
                except exceptions as e:
                    _attempts -= 1
                    if _attempts > 0:
                        logger.warning(
                            f"Async function '{func.__name__}' failed: {e}. "
                            f"Retrying in {_delay:.2f} seconds... ({_attempts} attempts left)"
                        )
                        await asyncio.sleep(_delay) # Use asyncio.sleep for non-blocking delay
                        _delay *= backoff_factor
                    else:
                        logger.error(f"Async function '{func.__name__}' failed after {attempts} attempts: {e}")
                        raise # Re-raise the last exception if all attempts fail
        return wrapper
    return decorator

def async_circuit_breaker(failure_threshold=5, recovery_timeout_seconds=60):
    """
    A simple asynchronous circuit breaker decorator to prevent repeated calls to a failing service.

    Args:
        failure_threshold (int): Number of consecutive failures before opening the circuit.
        recovery_timeout_seconds (int): Time in seconds to wait before attempting to close the circuit.
    """
    # State: 0=CLOSED, 1=OPEN, 2=HALF_OPEN
    # Using a list/dict to make it mutable within the closure
    state = {'status': 0, 'failures': 0, 'last_failure_time': 0}

    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            current_time = time.time()

            if state['status'] == 1: # OPEN
                if current_time - state['last_failure_time'] > recovery_timeout_seconds:
                    state['status'] = 2 # Move to HALF_OPEN
                    logger.info(f"Circuit for '{func.__name__}' is HALF_OPEN. Attempting recovery.")
                else:
                    logger.warning(f"Circuit for '{func.__name__}' is OPEN. Skipping call.")
                    raise CircuitBreakerOpenError(f"Circuit for '{func.__name__}' is OPEN. Try again later.")
            
            try:
                result = await func(*args, **kwargs) # Await the function call
                if state['status'] == 2: # HALF_OPEN, successful call
                    state['status'] = 0 # Close circuit
                    state['failures'] = 0
                    logger.info(f"Circuit for '{func.__name__}' is CLOSED. Recovery successful.")
                return result
            except Exception as e:
                state['failures'] += 1
                state['last_failure_time'] = current_time
                if state['failures'] >= failure_threshold:
                    state['status'] = 1 # Open circuit
                    logger.error(f"Circuit for '{func.__name__}' is OPEN. Consecutive failures: {state['failures']}. Error: {e}")
                else:
                    logger.warning(f"Circuit for '{func.__name__}' failed. Failures: {state['failures']}. Error: {e}")
                raise # Re-raise the original exception

        return wrapper
    return decorator

# Example Usage:
# from src.utils.decorators import async_retry, async_circuit_breaker
# from src.utils.exceptions import EventBusError, DatabaseError

# @async_retry(attempts=5, delay_seconds=2, exceptions=(EventBusError, DatabaseError))
# async def send_message_to_queue():
#     # ... async code that might fail
#     pass

# @async_circuit_breaker(failure_threshold=3, recovery_timeout_seconds=300)
# async def call_external_api():
#     # ... async code that might fail frequently
#     pass
