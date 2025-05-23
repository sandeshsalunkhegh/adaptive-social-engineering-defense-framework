# src/utils/logger.py
import logging
from src.config.settings import settings

def get_logger(name: str):
    logger = logging.getLogger(name)
    logger.setLevel(settings.LOG_LEVEL)

    # Avoid adding multiple handlers if logger already exists
    if not logger.handlers:
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

        # Console handler
        ch = logging.StreamHandler()
        ch.setFormatter(formatter)
        logger.addHandler(ch)

        # File handler (optional, good for debugging)
        # fh = logging.FileHandler(f"logs/{name}.log")
        # fh.setFormatter(formatter)
        # logger.addHandler(fh)

    return logger

# Example usage:
# from src.utils.logger import get_logger
# logger = get_logger(__name__)
# logger.info("This is an info message.")
