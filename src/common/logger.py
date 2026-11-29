# cấu hình log dùng chung cho pipeline
import logging
import sys

def get_logger(job_name: str, batch_id: str = "-", level: str = "INFO") -> logging.LoggerAdapter:

    base_logger = logging.getLogger(job_name)
    # Fallback về INFO nếu truyền level không hợp lệ
    base_logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    base_logger.propagate = False

    # Chỉ gắn handler 1 lần để tránh lặp log khi gọi lại cùng job_name
    if not base_logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="[%(asctime)s] [%(levelname)s] [%(name)s] [batch=%(batch_id)s] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        base_logger.addHandler(handler)

    return logging.LoggerAdapter(base_logger, {"batch_id": batch_id})

