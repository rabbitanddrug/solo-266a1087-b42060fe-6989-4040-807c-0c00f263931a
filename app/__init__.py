"""ASGI entrypoint used by ``uvicorn app.main:app``."""

from __future__ import annotations

import logging

# The service logs migration/startup diagnostics under the ``app`` logger.
# Uvicorn's default logging configuration only attaches handlers to its own
# ``uvicorn.*`` loggers, so give the package logger a stderr handler at INFO
# unless the host (pytest, a custom logging config) already configured it.
_app_logger = logging.getLogger("app")
if not _app_logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    )
    _app_logger.addHandler(_handler)
    _app_logger.setLevel(logging.INFO)
