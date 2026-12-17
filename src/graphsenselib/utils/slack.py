import json
import logging
import os
import re
import sys
from contextlib import contextmanager
from typing import Dict, List, Optional

from click.exceptions import Exit, ClickException
import requests

from .errorhandling import get_exception_digest
from .generic import filter_sensitive_sys_argv

logger = logging.getLogger(__name__)

# (connect, read) timeout for Slack webhook posts. Without it requests.post
# blocks forever; on the async error path (500 handler, report_tag) that would
# freeze the event loop when the webhook host is unreachable.
_SLACK_TIMEOUT = (3.05, 10)

# The secret of a webhook is its URL path (/services/T.../B.../<token>), and
# requests/urllib3 put it into the text of their connection errors.
_WEBHOOK_PATH = re.compile(r"/services/[A-Za-z0-9_/-]+")


class SlackWebhookError(Exception):
    """A webhook post failed; the message carries no part of the URL."""


def redact_webhooks(text: str) -> str:
    """Replace Slack webhook paths in ``text`` with a placeholder."""
    return _WEBHOOK_PATH.sub("/services/<redacted>", text)


def post_to_webhook(url: str, timeout=_SLACK_TIMEOUT, **kwargs) -> requests.Response:
    """requests.post to a webhook; a network error is raised without the URL.

    ``from None`` drops the original exception from the chain, so neither its
    message nor a logged traceback shows the webhook path.
    """
    try:
        return requests.post(url, timeout=timeout, **kwargs)
    except requests.RequestException as e:
        raise SlackWebhookError(
            f"{type(e).__name__}: {redact_webhooks(str(e))}"
        ) from None


class SlackLogHandler(logging.Handler):
    def __init__(self, webhook_url, environment: Optional[str] = None):
        super().__init__()
        self.webhook_url = webhook_url
        self.environment = environment

    def emit(self, record):
        log_entry = self.format(record)
        prefix = (
            f"Message from environment: {self.environment}\n"
            if self.environment
            else ""
        )
        payload = {
            "text": f"{prefix}{log_entry}",
        }
        post_to_webhook(self.webhook_url, data=json.dumps(payload))


class ClickSlackErrorNotificationContext:
    def __init__(self, webhooks: List[str]):
        self.hooks = webhooks

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        e = sys.exc_info()[1]
        if isinstance(e, Exit) and (e.exit_code == 0 or e.exit_code == 911):
            # this is how click communicated all is well
            return
        if isinstance(e, ClickException):
            return
        if (
            isinstance(e, SystemExit)
            and e.code is not None
            and ((e.code > 10) or (e.code == 0))  # ty: ignore[unsupported-operator]
        ):
            # Exit code 911 is used when lockfile is already used in
            # delta updates we don't what notifications for that
            # exit codes are chosen such that only below 10 are critical
            return
        if isinstance(e, KeyboardInterrupt):
            return
        if e is not None:
            for hook in self.hooks:
                try:
                    ret = send_exception_digest_to_slack(e, hook)
                    if ret.status_code != 200:
                        logger.error(
                            f"Failed to send exception detail to slack - {e}. "
                            f"Got status code {ret}, url wrong?"
                        )
                except Exception as e:
                    logger.error(f"Failed to send exception detail to slack - {e}")
        return False


@contextmanager
def on_exception_notify_slack(webhooks: List[str]):
    try:
        yield
    except Exception as e:
        for hook in webhooks:
            try:
                ret = send_exception_digest_to_slack(e, hook)
                if ret.status_code != 200:
                    logger.error(
                        f"Failed to send exception detail to slack - {e}. "
                        f"Got status code {ret}, url wrong?"
                    )
            except Exception as e:
                logger.error(f"Failed to send exception detail to slack - {e}")
        raise e


def send_exception_digest_to_slack(ex, webhook: str):
    machine = os.uname()
    machine_str = f"{machine.nodename} ({machine.sysname})"

    masked_argv = filter_sensitive_sys_argv()
    return send_message_to_slack(
        f"{get_exception_digest(ex)} \n"
        f"in {' '.join(masked_argv)}.\n"
        f"on {machine_str}\n"
        "Check the logs for more detail.",
        webhook,
    )


def send_message_to_slack(msg: str, webhook: str):
    return send_payload_to_slack({"text": msg}, webhook)


def send_payload_to_slack(payload: Dict, webhook: str):
    """Send a payload to slack via a webhook

    Args:
        payload (dict): is teh
        webhook (str): Webhook url.

    Returns:
        HTTP response code, i.e. <Response [503]>
    """
    headers = {"Content-type": "application/json"}
    return post_to_webhook(webhook, data=json.dumps(payload), headers=headers)
