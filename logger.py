import logging
import os

def setup_logger(name: str, level: int = logging.INFO, log_file: str = None) -> logging.Logger:
    
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Create formatter
    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

    # Always add console handler if not present
    if not any(isinstance(h, logging.StreamHandler) for h in logger.handlers):
        console_handler = logging.StreamHandler()
        console_handler.setLevel(level)
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

    # Add file handler if log_file is specified and not already present
    if log_file and not any(isinstance(h, logging.FileHandler) and h.baseFilename.endswith(log_file.split('/')[-1]) for h in logger.handlers):
        # Create logs directory if it doesn't exist
        log_dir = os.path.dirname(log_file)
        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir)

        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger

# Create a default logger for the RaftBasic module with file logging
logger = setup_logger('RaftBasic', log_file='logs/raft.log')

# Removed demo logger and demo log file usage per user request
# demo_logger = setup_logger('RaftDemo', log_file='logs/demo.log')