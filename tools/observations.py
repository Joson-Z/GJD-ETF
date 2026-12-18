"""Descriptive observations only. Never emit or register a trading signal."""
from statistics import median
from pathlib import Path
import json

ROOT = Path(__file__).resolve().parents[1]
INDEX = {'sh000300':'沪深300','sh000001':'上证指数','sh000688':'科创50'}


def stats(xs):
    return [len(xs),sum(x>0 for x in xs),round(median(xs),2) if xs else None]


def seasons(quotes):
    days = sorted(quotes)
    p = [quotes[d] for d in days]
    out = []
    for shift in (-6,0):
        events = []
        for j in range(1,len(days)):
            if days[j][:4]==days[j-1][:4] or days[j][5:7]!='01' or days[j-1][5:7]!='12':
                continue
            i = j+shift
            if i<5 or i+11>=len(p) or days[j][:4]<'2007':
                continue
            entry=p[i+1]
            events.append([days[i+1],p[i]>p[i-5],100*(p[i+11]/entry-1),
                           100*(min(p[i+1:i+12])/entry-1)])
        chase=[r for r in events if r[1]]
        out.append(dict(all=stats([r[2] for r in events]),up=stats([r[2] for r in chase]),
                        worst=round(min(r[3] for r in chase),2) if chase else None,
                        years=[[d,u,round(x,2),round(low,2)] for d,u,x,low in events]))
    return out


def season_table(end):
    table={}
    for code,name in INDEX.items():
        path=ROOT/'data'/f'yearend-{code}.json'
        if path.exists():
            quotes=json.loads(path.read_text('utf8'))
            table[name]=seasons({d:v for d,v in quotes.items() if d<=end})
    return table


def direction(a,b):
    if not a or not b or not a[0] or not b[0] or not a[2] or not b[2]:
        return None
    if abs(b[0]/a[0]-1)>.21:
        return None
    def sign(x):
        return '+' if x>0 else '-' if x<0 else '='
    return sign(b[0]-a[0])+sign(b[2]-a[2])


def divergence(rows):
    kinds=[None]+[direction(a,b) for a,b in zip(rows,rows[1:])]
    result={}
    for key in ('++','+-','-+','--','-='):
        periods=[]
        for h in (1,5,10,20):
            match,control=[],[]
            for i in range(1,len(rows)-h):
                k=kinds[i]
                if not k or k[0]!=key[0]:
                    continue
                window=rows[i:i+h+1]
                if any(not x or not x[0] for x in window) or any(abs(b[0]/a[0]-1)>.21 for a,b in zip(window,window[1:])):
                    continue
                (match if k==key else control).append(100*(window[-1][0]/window[0][0]-1))
            periods.append([stats(match),stats(control)])
        result[key]=periods
    return dict(last=kinds[-1],history=result)


if __name__=='__main__':
    import akshare as ak
    for code in INDEX:
        df=ak.index_zh_daily_sina(symbol=code)
        quotes={str(x.date):float(x.close) for x in df.itertuples()}
        if len(quotes)<1000 or not all(v>0 for v in quotes.values()):
            raise ValueError(code)
        path=ROOT/'data'/f'yearend-{code}.json'
        temp=path.with_suffix('.tmp')
        temp.write_text(json.dumps(quotes,allow_nan=False),'utf8')
        temp.replace(path)
