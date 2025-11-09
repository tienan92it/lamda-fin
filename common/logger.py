"""
Centralized logging configuration for the application.
Uses Python's standard logging with JSON formatting.
"""

import logging
import sys
from pythonjsonlogger import jsonlogger
from common.config import settings


def setup_logger(name: str) -> logging.Logger:
    """
    Set up a logger with JSON formatting.
    
    Args:
        name: Logger name (usually __name__ of the module)
        
    Returns:
        Configured logger instance
    """
    logger = logging.getLogger(name)
    
    # Avoid adding handlers multiple times
    if logger.hasHandlers():
        return logger
    
    logger.setLevel(getattr(logging, settings.log_level.upper()))
    
    # Console handler with JSON formatter
    handler = logging.StreamHandler(sys.stdout)
    formatter = jsonlogger.JsonFormatter(
        fmt='%(asctime)s %(name)s %(levelname)s %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    
    return logger


# Default application logger
logger = setup_logger("lambda-fin")

