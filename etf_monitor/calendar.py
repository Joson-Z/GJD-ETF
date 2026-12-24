import logging
from datetime import date, timedelta

from .core import Settings, local_now

LOG = logging.getLogger(__name__)
ONE_DAY = timedelta(days=1)
# 上交所和深交所公布的年度安排（含国办发明电〔2026〕10号及沪深交易所2027年休市公告）。周末由 is_open 处理。
OFFICIAL = {
    2025: ("01-01", "01-28/02-04", "04-04/04-06", "05-01/05-05", "05-31/06-02", "10-01/10-08"),
    2026: ("01-01/01-03", "02-15/02-23", "04-04/04-06", "05-01/05-05", "06-19/06-21",
           "09-25/09-27", "10-01/10-07"),
    2027: ("01-01/01-03", "02-05/02-13", "04-03/04-05", "05-01/05-05", "06-09",
           "09-15", "10-01/10-07"),
}


class CalendarUnavailable(RuntimeError):
    pass


def official_days() -> dict[int, set[date]]:
    years = {}
    for year, holidays in OFFICIAL.items():
        closed = set()
        for holiday in holidays:
            first, _, last = holiday.partition("/")
            start = date.fromisoformat(f"{year}-{first}")
            end = date.fromisoformat(f"{year}-{last or first}")
            closed.update(start + ONE_DAY * offset for offset in range((end - start).days + 1))
        years[year] = closed
    return years


def archive_session(day: date, *, warn=False) -> date:
    """Return the last confirmed session on or before day. Never guess a holiday."""
    closed = official_days()
    limit = date(max(closed), 12, 31)
    if warn and day >= limit - timedelta(days=30):
        LOG.warning("交易日历仅覆盖至 %s，请核对下一年度交易所公告", limit)
    while day.year in closed:
        if day.weekday() < 5 and day not in closed[day.year]:
            return day
        day -= ONE_DAY
    raise CalendarUnavailable(f"交易日历未覆盖 {day.year}，保留上次完整版本")


class TradingCalendar:
    def __init__(self, db, settings: Settings):
        self.db = db
        self.settings = settings
        self.official = official_days()
        self.remote_days = {date.fromisoformat(row[0]) for row in db.execute("SELECT day FROM trade_days")}
        self.remote_start = min(self.remote_days, default=date.max)
        self.remote_end = max(self.remote_days, default=date.min)
        self.refresh_attempted = False

    def refresh(self) -> None:
        self.refresh_attempted = True
        try:
            import akshare as ak

            new_days = {date.fromisoformat(str(value)[:10]) for value in ak.calendar_trade_date_hist_sina()["trade_date"]}
            if not new_days:
                raise ValueError("交易日历为空")
        except Exception as exc:
            LOG.warning("新浪交易日历刷新失败 (%s)", type(exc).__name__)
            return
        self.remote_days = new_days
        self.remote_start, self.remote_end = min(new_days), max(new_days)
        for year, closed_set in self.official.items():
            yr_start, yr_end = max(date(year, 1, 1), self.remote_start), min(date(year, 12, 31), self.remote_end)
            if yr_start <= yr_end:
                diffs = [
                    cur
                    for offset in range((yr_end - yr_start).days + 1)
                    if (cur := yr_start + ONE_DAY * offset).weekday() < 5
                    and ((cur not in closed_set) != (cur in new_days))
                ]
                if diffs:
                    LOG.warning("新浪交易日历与本地 %d 年官方休市表存在 %d 天不一致（如 %s），保留本地官方表", year, len(diffs), diffs[0])
        with self.db:
            self.db.execute("DELETE FROM trade_days")
            self.db.executemany("INSERT INTO trade_days VALUES (?)", ((day.isoformat(),) for day in new_days))

    def is_open(self, day: date) -> bool:
        if day in self.settings.extra_open:
            return True
        if day in self.settings.extra_closed or day.weekday() >= 5:
            return False
        if day.year in self.official:
            return day not in self.official[day.year]
        # Future dates use the calendar only if it contains a later session or this session.
        possibly_stale = self.remote_end < day + timedelta(days=15)
        if not self.refresh_attempted and possibly_stale and day >= local_now().date() - timedelta(days=60):
            self.refresh()
        if not self.refresh_attempted and not self.remote_days:
            self.refresh()
        if self.remote_start <= day <= self.remote_end:
            return day in self.remote_days
        raise CalendarUnavailable(f"交易日历未覆盖 {day.isoformat()}")

    def previous(self, day: date, count: int) -> list[date]:
        history = []
        cursor = day
        while len(history) < count:
            cursor -= ONE_DAY
            if self.is_open(cursor):
                history.append(cursor)
        return history
