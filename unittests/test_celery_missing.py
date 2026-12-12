#!/usr/bin/env python3
"""
celery is optional: without it, importing coldoc_tasks.celery_tasks (as
coldoc_tasks_cli does at every start) must not log an error; asking for
celery (the `celery` commands, the Celery autostart) must.
"""

import os, sys, subprocess, unittest

srcdir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PROBE = r'''
import sys, logging
sys.modules['celery'] = None   # as if celery were not installed
records = []
class H(logging.Handler):
    def emit(self, r):
        records.append((r.levelno, r.getMessage()))
logging.getLogger().addHandler(H())
logging.getLogger().setLevel(logging.DEBUG)
import coldoc_tasks.celery_tasks as ct
assert ct.celery is None
at_import = [m for l, m in records if l >= logging.WARNING]
del records[:]
r1 = ct.main(['ping', 'nonexistent'])
from_main = [m for l, m in records if l >= logging.ERROR]
del records[:]
r2 = ct.tasks_daemon_autostart('nonexistent')
from_autostart = [m for l, m in records if l >= logging.ERROR]
print(repr((at_import, r1, from_main, r2, from_autostart)))
'''


class TestCeleryMissing(unittest.TestCase):

    def test_quiet_import_clear_errors_when_needed(self):
        env = dict(os.environ, PYTHONPATH=srcdir + os.pathsep + os.environ.get('PYTHONPATH', ''))
        r = subprocess.run([sys.executable, '-c', PROBE], capture_output=True, text=True,
                           env=env, cwd=srcdir, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        at_import, r1, from_main, r2, from_autostart = eval(r.stdout.strip().splitlines()[-1])
        self.assertEqual(at_import, [], 'no warning or error when celery is just missing')
        self.assertFalse(r1)
        self.assertTrue(any('celery' in m for m in from_main), from_main)
        self.assertFalse(r2)
        self.assertTrue(any('celery' in m for m in from_autostart), from_autostart)


if __name__ == '__main__':
    unittest.main()
