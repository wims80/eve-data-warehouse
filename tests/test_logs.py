"""Log lines: context fields as key=value pairs."""

import logging

from evedw.logs import ContextFilter, KeyValueFormatter, log_context


def test_refresh_context_reaches_the_line() -> None:
    record = logging.LogRecord(
        "evedw.jobs.refresh", logging.INFO, "", 0, "HTTP 404: marked deleted", None, None
    )
    with log_context(run_id="r1", kind="character", entity_id="90000001"):
        ContextFilter().filter(record)
    line = KeyValueFormatter().format(record)
    assert line.endswith("HTTP 404: marked deleted run_id=r1 kind=character entity_id=90000001")
