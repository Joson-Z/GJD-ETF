"""Cloud worker. Keep monitor access outside the network-facing collector."""
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from uuid import uuid4
from zoneinfo import ZoneInfo

if __package__:
    from .daily_channel import publish_daily
    from tools.outlook_sync import INSTALL, payload
else:
    from daily_channel import publish_daily
    from outlook_sync import INSTALL, payload

ROOT = Path(__file__).resolve().parent
SITE = Path('/var/www/guanchao')
URL = 'https://tt-insight.com/guanchao/'
TZ = ZoneInfo('Asia/Shanghai')
DYNAMIC = {'history','daily','trends','study','features','timeline','policy','wording','research','splits'}
ARCHIVE = {'case','matched','r003','review','close'}
LABEL = 'org.guanchao.job=refresh'
HEAD = ('<link rel="manifest" href="app.webmanifest" crossorigin="use-credentials">'
        '<link rel="icon" href="icon.svg"><meta name="apple-mobile-web-app-capable" content="yes"><title>')


def run(*args, data=None):
    return subprocess.run(args, check=True, input=data, stdout=subprocess.PIPE).stdout.strip()


def anonymous():
    if run('curl','-sS','--max-time','20','-o','/dev/null','-w','%{http_code}',URL) != b'401':
        raise RuntimeError('anonymous access check failed')


def validate_pages(bundle, folder):
    day = bundle['days'][-1]
    if datetime.strptime(day,'%Y-%m-%d').date().isoformat()!=day:
        raise ValueError('invalid dashboard day')
    pages = bundle['pages']
    if set(pages) != DYNAMIC | ARCHIVE:
        raise ValueError('unexpected detail pages')
    for key,html in pages.items():
        name = 'guanchao.html' if key=='case' else f'guanchao-{key}.html'
        if not html.strip() or (folder/'dist'/name).read_text('utf-8-sig')!=html:
            raise ValueError(f'detail mismatch: {key}')
        if key in {'daily','trends','study','features','timeline'}:
            match = re.search(r'"days"\s*:\s*(?=\[)',html)
            dates = json.JSONDecoder().raw_decode(html,match.end())[0] if match else []
            if not dates or dates[0 if key=='daily' else -1] != day:
                raise ValueError(f'stale detail: {key}')
        if key=='history' and f' 至 {day}</h1>' not in html:
            raise ValueError('stale detail: history')


def validate(folder):
    html = (folder/'dist/guanchao-app.html').read_text('utf8')
    packet = payload(html)
    bundle = json.JSONDecoder().raw_decode(html.split('const B=',1)[1])[0]
    if (bundle['daily'] != bundle['days'][-1] or len(bundle['pages']) != 15
            or set(bundle['pages']) != set(bundle['titles']) or '@BUNDLE' in html
            or '<title>' not in html or len(html)<100000):
        raise ValueError('incomplete dashboard')
    validate_pages(bundle,folder)
    return bundle['daily'],html.replace('<title>',HEAD,1).encode(),packet


def install(source):
    tmp = SITE/'.guanchao-refresh.new'
    run('sudo','-n','install','-m','644',source,tmp)
    run('sudo','-n','mv','-T',tmp,SITE/'index.html')


def publish(version):
    day,page,packet = version
    prior = ROOT/'previous.html'
    current = SITE/'index.html'
    anonymous()
    old = current.read_bytes()
    if day < max(page_day(old),snapshot_day()):
        raise ValueError('refusing older release')
    if old != page:
        prior.write_bytes(old)
        staged = ROOT/'candidate.html'
        staged.write_bytes(page)
        install(staged)
        try:
            if current.read_bytes() != page:
                raise RuntimeError('page digest mismatch')
            anonymous()
        except Exception:
            install(prior)
            raise
    print('page',day,hashlib.sha256(page).hexdigest())
    digest = hashlib.sha256(packet).hexdigest()
    result = run('docker','exec','-i','gjd-etf-monitor-1','python','-B','-c',INSTALL,digest,data=packet)
    if not result.endswith(digest[:12].encode()):
        raise RuntimeError('snapshot verification failed')
    print('snapshot',result.decode())


def page_day(raw):
    return json.JSONDecoder().raw_decode(raw.decode().split('const B=',1)[1])[0]['days'][-1]


def snapshot_day():
    code = ("import os,json,pathlib; from etf_monitor.outlook import FILE; "
            "p=pathlib.Path(os.environ['MONITOR_DB']).with_name(FILE); "
            "print(json.loads(p.read_bytes())['day'] if p.exists() else '')")
    return run('docker','exec','gjd-etf-monitor-1','python','-B','-c',code).decode()


def sync_dir(path):
    if os.name=='posix':
        fd = os.open(path,os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def record(name, fields):
    with tempfile.NamedTemporaryFile(dir=ROOT,delete=False) as f:
        f.write(json.dumps(fields,sort_keys=True).encode())
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name,ROOT/name)
    sync_dir(ROOT)


def switch(target):
    link = ROOT/('next-'+uuid4().hex)
    link.symlink_to(target.name, target_is_directory=True)
    link.replace(ROOT/'current')
    sync_dir(ROOT)


def finish(target,version):
    publish(version)
    switch(target)
    (ROOT/'pending').unlink()
    sync_dir(ROOT)


def period(now):
    return now.strftime('%Y%m%d')+('previous' if now.hour<16 else 'update')


def commit(target,version,slot):
    day,page,packet = version
    record('pending',dict(build=target.name,day=day,slot=slot,
                          page=hashlib.sha256(page).hexdigest(),
                          packet=hashlib.sha256(packet).hexdigest()))
    finish(target,version)


def recover(slot):
    path = ROOT/'pending'
    if not path.exists():
        return False
    try:
        saved = json.loads(path.read_text())
        if not isinstance(saved,dict) or not re.fullmatch(r'build-[0-9]{8}-[0-9]{6}',saved['build']):
            raise ValueError('legacy pending')
        target = ROOT/saved['build']
        if target.is_symlink():
            raise ValueError('unsafe build path')
        version = validate(target)
        day,page,packet = version
        if (day!=saved['day'] or hashlib.sha256(page).hexdigest()!=saved['page']
                or hashlib.sha256(packet).hexdigest()!=saved['packet']
                or saved['slot']!=slot):
            raise ValueError('changed build or expired period')
    except (KeyError,IndexError,TypeError,ValueError,FileNotFoundError,AttributeError) as exc:
        reason = type(exc).__name__
    else:
        if day>=max(page_day((SITE/'index.html').read_bytes()),snapshot_day()):
            print('recover',target.name,day)
            finish(target,version)
            return True
        reason = 'obsolete date'
    print('WARNING pending quarantined',reason)
    path.replace(ROOT/('rejected-'+uuid4().hex))
    sync_dir(ROOT)
    return False


def clean_collectors():
    # Only our labelled, abandoned jobs. The caller holds the single worker lock.
    ids = set(run('docker','ps','-aq','--no-trunc','--filter','label='+LABEL).decode().split())
    # Legacy jobs had no label. Require the old image, exact name and private mount.
    legacy = run('docker','ps','-aq','--no-trunc','--filter','name=^/guanchao-collect$').decode().strip()
    if legacy and re.fullmatch('[a-f0-9]{64}',legacy):
        fmt = '{{.Name}} {{.Config.Image}} {{range .Mounts}}{{.Source}}:{{.Destination}} {{end}}'
        info = run('docker','inspect','--format',fmt,legacy).decode().strip()
        prefix = '/guanchao-collect gjd-etf-monitor:latest '+str(ROOT)+'/'
        if info.startswith(prefix) and re.fullmatch(r'tmp[\w-]+/build:/work',info[len(prefix):]):
            ids.add(legacy)
        else:
            print('WARNING unrecognized legacy container left untouched')
    for cid in ids:
        if not re.fullmatch('[a-f0-9]{64}',cid):
            raise ValueError('invalid collector id')
        subprocess.run(['docker','stop','--time','8',cid],check=False,timeout=20)
        if run('docker','ps','-aq','--no-trunc','--filter','id='+cid):
            run('docker','rm',cid)


class UnitsPending(RuntimeError):
    """Collector exit 75 is reserved for late exchange shares."""


def collector_image():
    image = (ROOT/'collector-image').read_text().strip()
    if not re.fullmatch('sha256:[0-9a-f]{64}',image):
        raise ValueError('invalid collector image')
    return image


def cutoff(now):
    return str(now.date() - timedelta(days=int(now.hour < 16)))


def retry_units(now):
    path = ROOT/'status.json'
    if not path.exists() or (ROOT/'pending').exists():
        return
    last = json.loads(path.read_text())
    if last.get('state') != 'blocked' or last.get('error') != 'UnitsPending' or last.get('pending'):
        return
    started = datetime.fromisoformat(last['started']).astimezone(TZ)
    if not timedelta(0) <= now-started <= timedelta(hours=14) or cutoff(started) != cutoff(now):
        return
    source = (ROOT/'current').resolve(strict=True)
    name = 'guanchao-units-'+uuid4().hex
    try:
        result = subprocess.run([
            'docker','run','--rm','--pull=never','--name',name,'--label',LABEL,
            '--read-only','--tmpfs','/tmp:size=64m','--memory=400m','--cpus=0.5',
            '--user',f'{os.getuid()}:{os.getgid()}','--cap-drop','ALL',
            '--security-opt','no-new-privileges','--entrypoint','python',
            '-v',f'{source}:/work:ro','-w','/work',collector_image(),
            '-B','-m','tools.cloud_collect','probe',cutoff(now)],timeout=160)
    except subprocess.TimeoutExpired:
        subprocess.run(['docker','stop','--time','5',name],timeout=15,check=False)
        raise
    if result.returncode == 75:
        return
    result.check_returncode()
    if cutoff(datetime.now(TZ)) == cutoff(now):
        execute()


def refresh(now):
    mode = 'previous' if now.hour<16 else 'update'
    source = (ROOT/'current').resolve(strict=True)
    image = collector_image()
    with tempfile.TemporaryDirectory(dir=ROOT) as temp:
        candidate = Path(temp)/'build'
        # Never carry forward a generated page when its builder failed to run.
        skip = {'guanchao-'+key+'.html' for key in DYNAMIC | {'app'}}
        shutil.copytree(source,candidate,ignore=lambda path,names: skip if Path(path)==source/'dist' else set())
        result = subprocess.run(['docker','run','--rm','--name','guanchao-collect-'+uuid4().hex,
                        '--label',LABEL,'--memory=800m','--cpus=1',
                        '--user',f'{os.getuid()}:{os.getgid()}','--cap-drop','ALL',
                        '--security-opt','no-new-privileges','--entrypoint','python',
                        '-v',f'{candidate}:/work','-w','/work',image,
                        '-m','tools.cloud_collect',mode],timeout=1500)
        if result.returncode == 75:
            # Export raw bars only. Never switch current or release shares from this build.
            publish_daily(candidate, source, ROOT, datetime.now(TZ))
            raise UnitsPending('ETF shares unavailable')
        result.check_returncode()
        version = validate(candidate)
        target = ROOT/('build-'+now.strftime('%Y%m%d-%H%M%S'))
        candidate.rename(target)
        sync_dir(ROOT)
    commit(target,version,period(now))
    for item in sorted(ROOT.glob('build-20??????-??????'))[:-4]:
        if item.is_dir() and not item.is_symlink() and item != target:
            shutil.rmtree(item)


def status(state,**details):
    now = datetime.now(TZ).isoformat()
    record('status.json',dict(state=state,time=now,**details))
    # No logs, identifiers or error details in the dashboard response.
    record('public-status.json',dict(state=state,time=now,day=details.get('day')))
    tmp = SITE/'.refresh-status.new'
    run('sudo','-n','install','-m','644',ROOT/'public-status.json',tmp)
    run('sudo','-n','mv','-T',tmp,SITE/'refresh-status.json')


def notify_forward():
    # The paper worker owns its lock and decides whether this release is relevant.
    # A dispatch failure must never undo the release or mark a healthy page stale.
    try:
        subprocess.run(['sudo','-n','systemctl','start','--no-block',
                        'guanchao-paper-forward-retry.service'], check=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        print('WARNING forward dispatch failed; regular timer retained',type(exc).__name__,flush=True)


def execute():
    now = datetime.now(TZ)
    print('start',now.isoformat(),'period',period(now))
    try:
        clean_collectors()
        if not recover(period(now)):
            refresh(now)
    except Exception as exc:
        print('ERROR update blocked',type(exc).__name__,'pending',(ROOT/'pending').exists(),flush=True)
        status('blocked',started=now.isoformat(),error=type(exc).__name__,
               pending=(ROOT/'pending').exists())
        raise
    status('ok',started=now.isoformat(),day=page_day((SITE/'index.html').read_bytes()))
    notify_forward()


def main(args):
    import fcntl
    if args not in ([], ['--retry-units']):
        raise ValueError('invalid worker arguments')
    with (ROOT/'lock').open('a') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if args:
                print('skip units probe: busy')
                return
            raise
        if args:
            retry_units(datetime.now(TZ))
        else:
            execute()


if __name__ == '__main__':
    main(sys.argv[1:])
