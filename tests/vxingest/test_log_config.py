import logging
import os
import subprocess
import sys

import pytest

from vxingest.log_config import LOG_LEVEL_ENV_VAR, get_loglevel, parse_loglevel


def test_get_loglevel_defaults_to_info(monkeypatch):
    monkeypatch.delenv(LOG_LEVEL_ENV_VAR, raising=False)

    assert get_loglevel() == logging.INFO


def test_get_loglevel_ignores_debug_env_var(monkeypatch):
    monkeypatch.delenv(LOG_LEVEL_ENV_VAR, raising=False)
    monkeypatch.setenv("DEBUG", "true")

    assert get_loglevel() == logging.INFO


@pytest.mark.parametrize(
    ("loglevel", "expected"),
    [
        ("DEBUG", logging.DEBUG),
        ("info", logging.INFO),
        (" warning ", logging.WARNING),
        ("ERROR", logging.ERROR),
        ("CRITICAL", logging.CRITICAL),
    ],
)
def test_get_loglevel_uses_log_level_env_var(monkeypatch, loglevel, expected):
    monkeypatch.setenv(LOG_LEVEL_ENV_VAR, loglevel)
    monkeypatch.setenv("DEBUG", "true")

    assert get_loglevel() == expected


def test_parse_loglevel_rejects_unknown_loglevel():
    with pytest.raises(ValueError, match=LOG_LEVEL_ENV_VAR):
        parse_loglevel("VERBOSE")


@pytest.mark.parametrize(("level", "expected_debug_count"), [("INFO", 0), ("DEBUG", 1)])
def test_worker_logging_respects_listener_level(level, expected_debug_count):
    script = """
import logging
import queue

from vxingest.log_config import configure_logging, worker_log_configurer

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
log_queue = queue.Queue()
listener = configure_logging(log_queue)
worker_log_configurer(log_queue)
logger = logging.getLogger("worker")
logger.debug("worker-debug-message")
logger.info("worker-info-message")
listener.stop()
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        env={**os.environ, "LOG_LEVEL": level},
        capture_output=True,
        text=True,
        check=True,
    )

    assert result.stderr.count("worker-debug-message") == expected_debug_count
    assert result.stderr.count("worker-info-message") == 1
