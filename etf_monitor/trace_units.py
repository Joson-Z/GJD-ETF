"""Compare exchange-reported outstanding units on two observation dates."""
import argparse
from datetime import date

import akshare as ak


def exchange_rows(start, end):
    dates = [d.strftime("%Y%m%d") for d in (start, end)]
    for day in dates:
        yield ak.fund_etf_scale_sse(day).rename(columns={"统计日期": "日期"})
    yield ak.fund_scale_daily_szse(*dates, symbol="ETF")


def main():
    parser = argparse.ArgumentParser(description="核对历史实名持仓样本的全基金份额变化")
    parser.add_argument("start", type=date.fromisoformat)
    parser.add_argument("end", type=date.fromisoformat)
    args = parser.parse_args()
    if args.start >= args.end:
        parser.error("起始日期须早于结束日期")
    units = {}
    for frame in exchange_rows(args.start, args.end):
        for day, code, value in frame[["日期", "基金代码", "基金份额"]].dropna().itertuples(index=False, name=None):
            units[str(code), str(day)[:10]] = float(value)
    print(f"{args.start} 至 {args.end}｜全基金份额变化；申购人身份未知")
    for code in ("510300", "510310", "159919"):
        start = units.get((code, str(args.start)))
        end = units.get((code, str(args.end)))
        if start is None or end is None:
            print(f"{code} 起止数据不齐")
        else:
            print(f"{code} {start/1e8:.4f} → {end/1e8:.4f} 亿份，变化 {(end-start)/1e8:+.4f} 亿份")


if __name__ == "__main__":
    main()
