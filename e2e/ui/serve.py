#!/usr/bin/env python3
"""Serve the production builder and a temporary Chromium profile for one Endly run."""
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

project = Path(__file__).resolve().parents[2]
if sys.argv[1] == 'start':
    run = Path(tempfile.mkdtemp(prefix='fluxor-ui-')).resolve()
    print(f'runDir={run}', flush=True)
    with (run / 'browser.log').open('w') as log:
        process = subprocess.Popen([sys.executable, __file__, 'serve', str(run)],
                                   stdout=log, stderr=log, start_new_session=True)
    for _ in range(300):
        if (run / 'ready').exists():
            print((run / 'ready').read_text(), end='')
            sys.exit(0)
        if process.poll() is not None:
            sys.exit((run / 'browser.log').read_text())
        time.sleep(.1)
    (run / 'stop').touch()
    sys.exit(f'Browser startup timed out. See {run}/browser.log')

run = Path(sys.argv[2])
if sys.argv[1] == 'stop':
    (run / 'stop').touch()
    sys.exit(0)

chrome = (os.environ.get('CHROME_BIN') or shutil.which('chromium') or shutil.which('google-chrome')
          or '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome')
profile, downloads = run / 'profile', run / 'downloads'
(profile / 'Default').mkdir(parents=True)
downloads.mkdir()
(profile / 'Default/Preferences').write_text(json.dumps({'download': {
    'default_directory': str(downloads), 'prompt_for_download': False}}))
with ThreadingHTTPServer(('127.0.0.1', 0), partial(SimpleHTTPRequestHandler,
                         directory=str(project / 'ui/dist'))) as server:
    server.timeout = .2
    base = f'http://127.0.0.1:{server.server_port}'
    with subprocess.Popen([chrome, '--headless=new', '--remote-debugging-port=0',
                           f'--user-data-dir={profile}', '--no-first-run',
                           '--no-default-browser-check', '--window-size=1400,1000', 'about:blank']) as browser:
        try:
            deadline = time.monotonic() + 600
            while browser.poll() is None and time.monotonic() < deadline and not (run / 'stop').exists():
                port = profile / 'DevToolsActivePort'
                if not (run / 'ready').exists() and port.exists() and port.read_text().splitlines():
                    temp = run / 'ready.tmp'
                    temp.write_text(f'baseURL={base}\ndebugPort={int(port.read_text().splitlines()[0])}\n')
                    temp.replace(run / 'ready')
                server.handle_request()
        finally:
            browser.terminate()
            try:
                browser.wait(timeout=5)
            except subprocess.TimeoutExpired:
                browser.kill()
