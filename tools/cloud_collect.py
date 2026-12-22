"""Cloud-only retries for public sources, without changing research inputs."""
import sys
import time
from datetime import timedelta
from unittest.mock import patch

import requests

from tools import guanchao_daily, history
from etf_monitor.core import local_now
from etf_monitor.calendar import archive_session


def retry(fetch):
    def attempt(*args, **kwargs):
        for delay in (1, 3, None):
            try:
                return fetch(*args, **kwargs)
            except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
                if delay is None:
                    raise
                print('retry', fetch.__name__, delay, flush=True)
                time.sleep(delay)
    return attempt


def collect(mode, now=None):
    if mode not in ('previous', 'update'):
        raise ValueError(mode)
    now = now or local_now()
    previous = mode == 'previous'
    cutoff = now.date() - timedelta(days=int(previous or now.hour < 16))
    target = str(archive_session(cutoff, warn=True))
    print('mode',mode,'target',target,flush=True)
    with patch.object(guanchao_daily, 'fetch', retry(guanchao_daily.fetch)):
        guanchao_daily.refresh(end_day=target)
    with patch.object(history, 'request', retry(history.request)), patch.object(
            requests, 'get', retry(requests.get)):
        history.update(previous=previous, end_day=target)


if __name__ == '__main__':
    collect(sys.argv[1])
