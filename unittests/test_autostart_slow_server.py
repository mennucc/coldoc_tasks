#!/usr/bin/env python3

"""
Autostart must not remove the socket of a server that is still starting.

run this as
$ python3 unittests/test_autostart_slow_server.py
"""

import os, sys, unittest, tempfile, threading, time

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)
if sourcedir not in sys.path:
    sys.path.insert(0, sourcedir)

import coldoc_tasks.coldoc_tasks as CT
from coldoc_tasks.wrap_lockfile import mylockfile

# module level name, not mangled inside the class below
autostart_nolock = getattr(CT, '__tasks_daemon_autostart_nolock')


class TestAutostartSlowServer(unittest.TestCase):

    def _fake_server(self, tmpdir):
        " an infofile and a socket file, as left by a server that does not answer (yet) "
        info = os.path.join(tmpdir, 'info')
        sock = os.path.join(tmpdir, 'sock')
        with open(sock, 'w'):
            pass
        CT.tasks_server_writeinfo(info, sock, b'secret', os.getpid())
        return info, sock

    def test_socket_kept_while_the_infofile_is_locked(self):
        # a server holds the lock of the infofile for all its life, also while
        # it is starting (e.g. a slow django setup, longer than `timeout`):
        # its socket must not be removed, and no second server started
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_slow_') as tmpdir:
            info, sock = self._fake_server(tmpdir)
            with mylockfile(info):
                proc, info_ = autostart_nolock(infofile=info, opt='', timeout=0.3)
            self.assertTrue(os.path.exists(sock), 'the socket of a starting server was removed')
            self.assertIs(proc, False, 'a second server was started')

    def test_server_exiting_while_waiting(self):
        # the server holding the infofile exits (e.g. it was just stopped)
        # while autostart waits: then its socket is stale, as usual
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_slow_') as tmpdir:
            info, sock = self._fake_server(tmpdir)
            locked = threading.Event()
            def hold_lock():
                with mylockfile(info):
                    locked.set()
                    time.sleep(0.5)
            t = threading.Thread(target=hold_lock)
            t.start()
            locked.wait()
            try:
                proc, info_ = autostart_nolock(infofile=info, opt='noautostart', timeout=5)
            finally:
                t.join()
            self.assertIsNot(proc, False, 'autostart gave up, but the server had exited')
            self.assertFalse(os.path.exists(sock))

    def test_stale_socket_removed_when_unlocked(self):
        # nobody holds the lock: the socket is stale, and it is removed
        with tempfile.TemporaryDirectory(prefix='coldoc_tasks_slow_') as tmpdir:
            info, sock = self._fake_server(tmpdir)
            autostart_nolock(infofile=info, opt='noautostart', timeout=0.3)
            self.assertFalse(os.path.exists(sock))


if __name__ == '__main__':
    unittest.main()
