"""Publish the offline dashboard only. Reuse the project's pinned SSH host."""
import gzip
import hashlib
import json
from pathlib import Path
import re
import secrets
import sys
import time

import paramiko
import requests

ROOT=Path(__file__).resolve().parents[1]
BASE='https://tt-insight.com/guanchao/'
LOGIN=ROOT/'data/guanchao-access.txt'
REMOTE='/home/ubuntu/.guanchao-release'
SITE='/var/www/guanchao'
CONFIG='/etc/nginx/sites-available/tt-insight.com'
BLOCK="""
    # guanchao static dashboard
    location = /guanchao { return 301 /guanchao/; }
    location ^~ /guanchao/ {
        root /var/www;
        index index.html;
        autoindex off;
        auth_basic "Guanchao";
        auth_basic_user_file /etc/nginx/guanchao.htpasswd;
        add_header Cache-Control "private, no-store" always;
        add_header X-Frame-Options "SAMEORIGIN" always;
        add_header Referrer-Policy "no-referrer" always;
        gzip on;
        gzip_min_length 1024;
    }
"""
ICON="""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"><rect width="100" height="100" fill="#103c3b" rx="24"/><circle cx="68" cy="30" r="11" fill="#ffbc80"/><path stroke="#91e6cb" fill="none" stroke-width="8" stroke-linecap="round" d="M17 54 Q33 38 50 54 T83 54 M17 71 Q33 55 50 71 T83 71"/></svg>"""


def run(client,command):
    _,out,err=client.exec_command('set -eu; '+command,timeout=45)
    value=out.read().decode()
    if out.channel.recv_exit_status():
        raise RuntimeError(err.read().decode()[:280] or 'remote check failed')
    return value.strip()


def status(auth=None,body=False):
    r=requests.get(BASE,timeout=25,allow_redirects=False,auth=auth,stream=not body)
    with r:
        if not auth and r.headers.get("WWW-Authenticate") != 'Basic realm="Guanchao"':
            raise ValueError(f'unexpected authentication challenge (HTTP {r.status_code})')
        return r.status_code,hashlib.sha256(r.content).hexdigest() if body else None


def deploy(client,setup):
    def cmd(c):
        return run(client,c)
    cmd('mkdir -p -m 700 '+REMOTE)
    with client.open_sftp() as sftp:
        def put(name,content):
            if isinstance(content,str):
                content=content.encode()
            path=REMOTE+'/'+name
            compressed=name=='index.html'
            with sftp.open(path+'.gz' if compressed else path,'wb') as f:
                f.set_pipelined(True)
                f.write(gzip.compress(content,mtime=0) if compressed else content)
            if compressed:
                cmd(f'gzip -dc {path}.gz > {path}')
            if cmd('sha256sum '+path).split()[0]!=hashlib.sha256(content).hexdigest():
                raise ValueError('upload checksum')
        if setup:
            import bcrypt
            cfg=cmd('readlink -f /etc/nginx/sites-enabled/tt-insight.com')
            if cfg!=CONFIG:
                raise ValueError('unexpected config path')
            old=cmd('sudo -n cat '+CONFIG)
            if 'guanchao' in old or 'listen 443' not in old or old.count('    location = /market {')!=1:
                raise ValueError('check current routes')
            cmd('test ! -e '+SITE+' && test ! -e /etc/nginx/guanchao.htpasswd || exit 1')
            if not LOGIN.exists():
                with LOGIN.open('x',encoding='utf8') as f:
                    f.write(BASE+'\nobserver\n'+secrets.token_urlsafe(18)+'\n')
            password=LOGIN.read_text('utf8').splitlines()[2]
            put('auth','observer:'+bcrypt.hashpw(password.encode(),bcrypt.gensalt(11,prefix=b'2a')).decode()+'\n')
            put('config',old.replace('    location = /market {',BLOCK+'    location = /market {')+'\n')
            backup='/etc/nginx/guanchao-before-'+str(int(time.time()))
            cmd(f'''sudo -n install -d -m 755 {SITE}
sudo -n install -o root -g www-data -m 640 {REMOTE}/auth /etc/nginx/guanchao.htpasswd
sudo -n cp -p {CONFIG} {backup}
sudo -n install -m 644 {REMOTE}/config {CONFIG}
if ! sudo -n nginx -t || ! sudo -n systemctl reload nginx; then
 sudo -n cp -p {backup} {CONFIG}
 sudo -n nginx -t && sudo -n systemctl reload nginx
 exit 1
fi''')
            print('backup',backup,flush=True)
            time.sleep(1)
        auth=tuple(LOGIN.read_text('utf8').splitlines()[1:3])
        code=status()[0]
        print('anonymous',code,flush=True)
        if code!=401:
            raise ValueError('not protected')
        previous=status(auth)[0]
        print('authenticated',previous,flush=True)
        if previous not in (200,403,404):
            raise ValueError('login failed')
        html=(ROOT/'guanchao-app.html').read_text('utf8')
        if '@BUNDLE' in html or len(html)<100000:
            raise ValueError('invalid dashboard')
        html=html.replace('<title>', '<link rel="manifest" href="app.webmanifest" crossorigin="use-credentials"><link rel="icon" href="icon.svg"><meta name="apple-mobile-web-app-capable" content="yes"><title>',1)
        manifest=json.dumps(dict(name='观潮',short_name='观潮',start_url='./',scope='./',display='standalone',theme_color='#103c3b',icons=[dict(src='icon.svg',sizes='any',type='image/svg+xml')]))
        for name,content in [('icon.svg',ICON),('app.webmanifest',manifest),('index.html',html)]:
            put(name,content)
            cmd(f'sudo -n install -m 644 {REMOTE}/{name} {SITE}/.{name}.new && sudo -n mv -T {SITE}/.{name}.new {SITE}/{name}')
        code,digest=status(auth,True)
        if code!=200 or digest!=hashlib.sha256(html.encode()).hexdigest() or status()[0]!=401:
            raise ValueError('delivery check failed')
        print('verified',code,digest[:12])
        if __package__:
            from .outlook_sync import sync
        else:
            from outlook_sync import sync
        sync(client,html)


if __name__=='__main__':
    host=re.search("^HOST = '([^']+)'",(ROOT/'data/deploy_upgrade.py').read_text('utf8'),re.M)[1]
    with paramiko.SSHClient() as client:
        client.load_system_host_keys()
        client.connect(host,username='ubuntu',key_filename=str(Path.home()/'Downloads/gongsimiyao.pem'),
                       timeout=15,allow_agent=False,look_for_keys=False)
        client.get_transport().set_keepalive(20)
        deploy(client,sys.argv[1:]==['--setup'])
