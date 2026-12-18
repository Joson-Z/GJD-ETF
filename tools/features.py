"""Daily feature dictionary and retrospective values. No forward labels."""
import csv
import json
from pathlib import Path
from statistics import stdev
from tools.study import change, ranks

ROOT = Path(__file__).resolve().parents[1]


def features(data):
    catalog, values = {}, {}
    for name, row in data.items():
        p, u = row['p'], row['u']
        n = len(p)
        out = values[name] = {}

        def add(key, title, source, formula, usage, series, unit='%'):
            catalog[key] = [title, source, formula, usage, unit]
            out[key] = series

        for field, series, source, label in [('price',p,'行情','指数涨跌'),('units',u,'份额','样本总份额变化')]:
            for h in (1,5,10,20,60):
                use = '相似行情' if h==5 else '候选'
                if h==1:
                    use = 'R001' if field=='price' else 'R001 / R002'
                add(f'{field}_{h}',f'{h} 日{label}',source,
                    f'当日值 ÷ {h} 个交易日前的值 − 1',use,
                    [change(series,i-h,i) for i in range(n)])
        for h in (20,60,120,250):
            add(f'draw_{h}',f'{h} 日回撤','行情',f'当日收盘 ÷ 含当日最近 {h} 日最高收盘 − 1',
                '相似行情' if h==20 else '候选',
                [100*(v/max(p[i-h+1:i+1])-1) if i>=h-1 else None for i,v in enumerate(p)])
        for key in ('units_1','units_5','price_5','draw_20'):
            add(key+'_rank',catalog[key][0]+'分位',catalog[key][1],
                '此前 120 个交易日中严格小于今天数值的比例，不含今天，缺数不计算',
                'R001' if key=='units_1' else '相似行情',
                [None if (v:=ranks(out[key],i)) is None else v*100 for i in range(n)])
        for field, sign, title, source in [('price',-1,'连续下跌','行情'),('units',1,'连续扩份','份额')]:
            seq=[]
            for v in out[field+'_1']:
                if v is None:
                    seq.append(None)
                elif v*sign<=0:
                    seq.append(0)
                else:
                    seq.append(None if seq[-1] is None else seq[-1]+1)
            add(field+'_streak',title,source,'连续符合条件的交易日数，持平归零，起点不明时留空',
                'R001' if field=='price' else '候选',seq,'天')
        add('vol_20','20 日波动率','行情','最近 20 个日涨跌幅的样本标准差，未年化','候选',
            [stdev(out['price_1'][i-19:i+1]) if i>=20 else None for i in range(n)])
    counts = [None if None in day else sum(v>0 for v in day)
              for day in zip(*(r['units_1'] for r in values.values()))]
    catalog['breadth']=['同步扩份组数','份额','当日总份额增加的宽基组数，任一组缺数则留空','R002','组']
    for out in values.values():
        out['breadth']=counts
    return catalog,values


def build(days,data,cut=None):
    catalog,values=features(data)
    from tools.flows import extend
    controls=extend(days,data,catalog,values,cut)
    tmp=ROOT/'data/features.tmp'
    with tmp.open('w',encoding='utf-8-sig',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(['day','index',*catalog])
        for name,out in values.items():
            for i,d in enumerate(days):
                writer.writerow([d,name,*(out[key][i] for key in catalog)])
    tmp.replace(ROOT/'data/features.csv')
    payload=json.dumps(dict(controls=controls,days=days,catalog=catalog,values=values,
                            pools={k:v['c'] for k,v in data.items()}),allow_nan=False)
    html=(ROOT/'tools/features.html').read_text(encoding='utf-8-sig')
    temp=ROOT/'guanchao-features.tmp'
    temp.write_text(html.replace('@DATA',payload),encoding='utf8')
    temp.replace(ROOT/'guanchao-features.html')

    from tools.r003 import build as build_trial
    build_trial(days,data,values,cut)
    return values
