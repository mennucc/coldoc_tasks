#!/usr/bin/env python3

"""
Checks what the example systemd unit `etc/coldoc_tasks.service` relies on.

run this as
$ python3 unittests/test_systemd_unit.py
"""

import os, sys, unittest, tempfile, subprocess, signal, time, shutil

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)
if sourcedir not in sys.path:
    sys.path.insert(0, sourcedir)

import coldoc_tasks.coldoc_tasks as CT

unit = os.path.join(sourcedir, 'etc', 'coldoc_tasks.service')


class TestSystemdUnit(unittest.TestCase):

    def _start_server(self, tmpdir):
        " start `coldoc_tasks_cli coldoc start INFO` in the foreground, as the unit does "
        info = os.path.join(tmpdir, 'info')
        env = dict(os.environ)
        env['PYTHONPATH'] = os.pathsep.join([sourcedir] + sys.path)
        env['TMPDIR'] = tmpdir
        env.pop('COLDOC_TASKS_AUTOSTART', None)
        proc = subprocess.Popen([sys.executable, '-m', 'coldoc_tasks.coldoc_tasks_cli', 'coldoc', 'start', info],
                                env=env, cwd=tmpdir,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        t = time.time() + 30
        ok = False
        while not ok and time.time() < t and proc.poll() is None:
            time.sleep(0.2)
            if os.path.isfile(info):
                ok = CT.task_server_check(info)[0]
        if not ok:
            proc.kill()
            proc.wait()
            self.fail('the server did not start')
        sock, auth, pid, other = CT.tasks_server_readinfo(info)
        self.assertEqual(pid, proc.pid)
        return proc, info, sock

    def test_sigint_cleans_up(self):
        # the unit uses KillSignal=SIGINT: `systemctl stop` then cleans up
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_unit_') as tmpdir:
            proc, info, sock = self._start_server(tmpdir)
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                self.fail('the server did not stop on SIGINT')
            sock_, auth_, pid_, other_ = CT.tasks_server_readinfo(info)
            self.assertIsNone(pid_, 'the info file still has the pid')
            self.assertFalse(os.path.exists(sock), 'the socket was not removed')
            self.assertFalse(CT.task_server_check(info)[0])

    def test_sigterm_does_not_clean_up(self):
        # why the unit sets KillSignal=SIGINT: on SIGTERM (systemd's default)
        # the server dies without cleanup, and the info file keeps the dead pid
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_unit_') as tmpdir:
            proc, info, sock = self._start_server(tmpdir)
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=30)
            sock_, auth_, pid_, other_ = CT.tasks_server_readinfo(info)
            self.assertEqual(pid_, proc.pid)
            self.assertFalse(CT.task_server_check(info)[0])

    def test_unit_kill_signal(self):
        with open(unit) as f:
            lines = [l.strip() for l in f]
        self.assertIn('KillSignal=SIGINT', lines)
        self.assertIn('Type=simple', lines)
        execstart = [l for l in lines if l.startswith('ExecStart=')]
        self.assertEqual(len(execstart), 1)
        self.assertIn('coldoc_tasks_cli coldoc django_start', execstart[0])

    @unittest.skipUnless(shutil.which('systemd-analyze'), 'needs systemd-analyze')
    def test_unit_verify(self):
        # `systemd-analyze verify` also checks that the ExecStart program exists:
        # replace the example paths with existing ones
        with open(unit) as f:
            text = f.read()
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_unit_') as tmpdir:
            text = text.replace('/home/coldoc_sw/ColDoc_virtualenv/bin/coldoc_tasks_cli', shutil.which('true'))
            u = os.path.join(tmpdir, 'coldoc_tasks.service')
            with open(u, 'w') as f:
                f.write(text)
            r = subprocess.run(['systemd-analyze', 'verify', '--man=no', u],
                               capture_output=True, text=True)
            msg = [l for l in (r.stdout + r.stderr).splitlines()
                   if tmpdir in l or 'coldoc_tasks.service' in l]
            self.assertEqual(msg, [], '\n'.join(msg))


if __name__ == '__main__':
    unittest.main()
