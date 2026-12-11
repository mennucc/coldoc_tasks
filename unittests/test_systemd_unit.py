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

    def test_sigterm_cleans_up(self):
        # SIGTERM (the default of `kill` and of systemd) cleans up as SIGINT
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_unit_') as tmpdir:
            proc, info, sock = self._start_server(tmpdir)
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                self.fail('the server did not stop on SIGTERM')
            sock_, auth_, pid_, other_ = CT.tasks_server_readinfo(info)
            self.assertIsNone(pid_, 'the info file still has the pid')
            self.assertFalse(os.path.exists(sock), 'the socket was not removed')

    @unittest.skipUnless(hasattr(os, 'fork'), 'needs fork')
    def test_sigterm_still_kills_forked_children(self):
        # the jobs are forked from the server and inherit the handler; the
        # server terminates them with SIGTERM: they must die as before
        previous = CT._sigterm_as_sigint()
        self.assertIsNotNone(previous)
        try:
            r, w = os.pipe()
            pid = os.fork()
            if pid == 0:
                try:
                    os.close(r)
                    os.write(w, b'x')
                    time.sleep(60)
                finally:
                    os._exit(3)
            os.close(w)
            os.read(r, 1)
            os.close(r)
            os.kill(pid, signal.SIGTERM)
            _, status = os.waitpid(pid, 0)
            self.assertTrue(os.WIFSIGNALED(status), 'the child exited with %r' % status)
            self.assertEqual(os.WTERMSIG(status), signal.SIGTERM)
        finally:
            signal.signal(signal.SIGTERM, previous)

    def test_unit_kill_signal(self):
        with open(unit) as f:
            lines = [l.strip() for l in f]
        self.assertIn('KillSignal=SIGINT', lines)
        self.assertIn('Type=simple', lines)
        execstart = [l for l in lines if l.startswith('ExecStart=')]
        self.assertEqual(len(execstart), 1)
        self.assertIn('coldoc_tasks_cli coldoc django_start', execstart[0])

    def test_django_start_kwargs_are_known_to_run_server(self):
        # `coldoc_tasks_cli coldoc django_start` (as in the unit) passes the
        # settings to run_server, that warned "Some kwargs were ignored: {'pythonpath'}"
        class settings:
            COLDOC_TASKS_INFOFILE = '/nonexistent/info'
            COLDOC_TASKS_PYTHONPATH = '/nonexistent/code'
        kwargs = {}
        CT._read_django_settings(kwargs, settings)
        # used by tasks_django_server_start and tasks_server_start themselves
        for k in ('python', 'infofile', 'address', 'authkey'):
            kwargs.pop(k, None)
        self.assertEqual(set(kwargs).difference(CT.run_server_known_kwargs), set())

    def test_previous_run_results_not_passed_on(self):
        # after a clean stop the infofile records `runtime_exception` (and
        # `return_code`): at the next start they were read back and passed
        # to run_server, that logged "Some kwargs were ignored"
        seen = {}
        def fake_run_server(address, authkey, infofile, **kwargs):
            seen.update(kwargs)
            kwargs['return_code'] = True
            return kwargs
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_unit_') as tmpdir:
            info = os.path.join(tmpdir, 'info')
            CT.tasks_server_writeinfo(info, os.path.join(tmpdir, 'sock'), b'secret', None,
                                      tempdir=tmpdir, return_code=True,
                                      runtime_exception="KeyboardInterrupt('signal 15')",
                                      cleanup_exception='x')
            real = CT.run_server
            CT.run_server = fake_run_server
            try:
                CT.tasks_server_start(info)
            finally:
                CT.run_server = real
        self.assertTrue(seen, 'run_server was not called')
        self.assertEqual(set(seen).difference(CT.run_server_known_kwargs), set())

    def test_unit_coldoc_src_root(self):
        # ColDoc logs an error if COLDOC_SRC_ROOT is unset, and warns if it is
        # not the parent of the ColDocDjango directory in PYTHONPATH
        env = {}
        with open(unit) as f:
            for l in f:
                if l.startswith('Environment='):
                    k, v = l.strip()[len('Environment='):].split('=', 1)
                    env[k] = v
        self.assertIn('COLDOC_SRC_ROOT', env)
        self.assertEqual(os.path.join(env['COLDOC_SRC_ROOT'], 'ColDocDjango'), env['PYTHONPATH'])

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
