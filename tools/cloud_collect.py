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


def target_day(mode, now):
    if mode not in ('previous', 'update'):
        raise ValueError(mode)
    cutoff = now.date() - timedelta(days=int(mode == 'previous' or now.hour < 16))
    return str(archive_session(cutoff, warn=True))


def probe(cutoff, now=None):
    """Read both exchanges without touching the archive or building a page."""
    now = now or local_now()
    if cutoff != str(now.date() - timedelta(days=int(now.hour < 16))):
        raise ValueError('expired units probe')
    day = target_day('update', now)
    found = {}
    for prefix, fetch, arg in [('5', history.sh, day), ('1', history.sz, (day, day))]:
        for code, session, value in retry(fetch)(arg):
            if code not in history.codes or not code.startswith(prefix) or session != day:
                continue
            if type(value) is not int or value <= 0 or found.get(code, value) != value:
                raise history.UnitsPending(f'{day} invalid or conflicting shares {code}')
            found[code] = value
    missing = history.codes - found.keys()
    print('probe', day, 'units', len(found), '/', len(history.codes), flush=True)
    if missing:
        raise history.UnitsPending(f'{day} missing shares {sorted(missing)}')


def collect(mode, now=None):
    target = target_day(mode, now or local_now())
    previous = mode == 'previous'
    print('mode',mode,'target',target,flush=True)
    with patch.object(guanchao_daily, 'fetch', retry(guanchao_daily.fetch)):
        guanchao_daily.refresh(end_day=target)
    with patch.object(history, 'request', retry(history.request)), patch.object(
            requests, 'get', retry(requests.get)):
        history.update(previous=previous, end_day=target)


def main(args):
    try:
        if len(args) == 2 and args[0] == 'probe':
            probe(args[1])
        elif len(args) == 1:
            collect(args[0])
        else:
            raise ValueError('invalid collector arguments')
    except history.UnitsPending as exc:
        print('UnitsPending', exc, flush=True)
        return 75
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
