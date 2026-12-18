"""Optional Playwright smoke test, using installed Edge and a new temporary context."""
from pathlib import Path
import sys
from playwright.sync_api import sync_playwright

ROOT=Path(__file__).resolve().parents[1]
url=(ROOT/'guanchao-app.html').as_uri()
options={}
if sys.argv[1:]==['--online']:
    url='https://tt-insight.com/guanchao/'
    _,user,password=(ROOT/'data/guanchao-access.txt').read_text('utf8').splitlines()
    options['http_credentials']=dict(origin='https://tt-insight.com',username=user,password=password)
with sync_playwright() as pw:
    browser=pw.chromium.launch(channel='msedge',headless=True)
    for w in (360,412,1024):
        page=browser.new_page(viewport={'width':w,'height':810},is_mobile=w<500,has_touch=w<500,**options)
        page.set_default_timeout(4000)
        errors=[]
        page.on('pageerror',lambda e:errors.append(str(e)))
        response=page.goto(url,timeout=60000)
        if options:
            assert response.status==200 and page.url==url
            page.locator('#bar button').wait_for()
            print(page.evaluate('[D,B.daily,B.count]'),flush=True)
        for i in range(5):
            page.locator('.tabs a').nth(i).click()
            page.wait_for_selector(f'.tabs a[href="#{i}"].on')
            assert page.locator('#view').evaluate('(e)=>e.scrollWidth<=e.clientWidth'),(w,i)
            if i==0:
                assert all(x in page.inner_text('main') for x in ('市场风险观察','政策托底观察','下个交易日看什么'))
            if i==4:
                assert '跨年追涨复盘' in page.inner_text('main')
                page.locator('main details details summary').first.click()
                assert page.locator('main details details .line').first.is_visible()
                research=page.locator('article').filter(has_text='半导体设备 · 下跌扩份研究')
                assert research.locator('details').count()==9
                research.locator('summary').last.click()
                assert research.locator('details').last.locator('.row').last.is_visible()
                assert page.locator('#view').evaluate('(e)=>e.scrollWidth<=e.clientWidth')
            if i==3:
                page.select_option('#watchCode','588170')
                assert '等待下一交易日' in page.inner_text('#watch')
                page.select_option('#watchDay',page.evaluate('B.days.at(-5)'))
                assert '离场后 4 个交易日' in page.inner_text('#watch')
                assert page.locator('#watch svg').count()==1
                assert page.locator('#watch details').count()>=4
                page.locator('#watch details').first.evaluate('e=>e.open=true')
                assert page.locator('#view').evaluate('(e)=>e.scrollWidth<=e.clientWidth')
                if w==360:
                    print(page.locator('#watch article p').first.inner_text(),page.locator('#watch strong').inner_text())
        page.locator('.tabs a').first.click()
        page.locator('main a[href*="timeline"]').first.click()
        event=page.url.split('/')[-1]
        frame=page.frame_locator('iframe')
        frame.locator('#title').wait_for()
        assert frame.locator('#event').input_value()==event
        page.locator('.tabs a').nth(1).click()
        page.locator('a[href="#1/policy"]').click()
        frame.locator('article:visible a').first.click()
        frame.locator('#title').wait_for()
        assert frame.locator('#event').input_value()==page.url.split('/')[-1]
        for key in page.evaluate('Object.keys(B.pages)'):
            page.evaluate("key=>location.hash='4/'+key",key)
            page.locator('iframe').wait_for()
            page.wait_for_function("key=>document.querySelector('iframe')?.title===B.titles[key]",arg=key)
            frame.locator('body').wait_for()
            if frame.locator('html').evaluate('(e)=>e.scrollWidth>e.clientWidth+1'):
                errors.append('overflow '+key)
        print(w,errors,flush=True)
        assert not errors,errors
        page.close()
    browser.close()
