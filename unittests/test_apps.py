#!/usr/bin/env python3

" tests of `coldoc_tasks.apps.autostart` (the Django app), with fake settings and servers "

import os, sys, unittest, logging, types
from os.path import join as osjoin
from unittest import mock

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)
if sourcedir not in sys.path:
    sys.path.insert(0, sourcedir)

try:
    import django
except ImportError:
    django = None

if django is not None:
    import coldoc_tasks.apps as A
    import coldoc_tasks.coldoc_tasks as CT


@unittest.skipIf(django is None, "must install `django` for this test")
class TestAutostart(unittest.TestCase):

    def setUp(self):
        self.old_env = os.environ.get('COLDOC_TASKS_AUTOSTART')

    def tearDown(self):
        if self.old_env is None:
            os.environ.pop('COLDOC_TASKS_AUTOSTART', None)
        else:
            os.environ['COLDOC_TASKS_AUTOSTART'] = self.old_env

    def test_uses_given_settings(self):
        " the coldoc server is started with `sett_`, not the global Django settings (BUGS26 T20) "
        os.environ['COLDOC_TASKS_AUTOSTART'] = 'coldoc'
        sett = types.SimpleNamespace(COLDOC_TASKS_AUTOSTART='coldoc')
        with mock.patch.object(CT, 'tasks_daemon_django_autostart', return_value=(1234, 'info')) as m:
            A.autostart(sett)
        self.assertEqual(m.call_count, 1)
        self.assertIs(m.call_args[0][0], sett)
        self.assertEqual(sett.COLDOC_TASKS_AUTOSTART_COLDOC_PROC, 1234)

    def test_empty_keywords(self):
        " an empty setting or a trailing comma is not an unknown keyword (BUGS26 T20) "
        for env, setting in (('coldoc,', ''), ('coldoc', 'coldoc,'), ('coldoc', ' ')):
            with self.subTest(env=env, setting=setting):
                os.environ['COLDOC_TASKS_AUTOSTART'] = env
                sett = types.SimpleNamespace(COLDOC_TASKS_AUTOSTART=setting)
                with mock.patch.object(CT, 'tasks_daemon_django_autostart', return_value=(1, 'i')):
                    with self.assertLogs(A.logger, level='DEBUG') as cm:
                        A.logger.debug('start')
                        A.autostart(sett)
                errors = [r for r in cm.records if r.levelno >= logging.ERROR]
                self.assertEqual([r.getMessage() for r in errors], [])

    def test_exception_does_not_escape(self):
        " an exception while starting a server does not leave `ready()` (BUGS26 T20) "
        os.environ['COLDOC_TASKS_AUTOSTART'] = 'coldoc'
        sett = types.SimpleNamespace(COLDOC_TASKS_AUTOSTART='coldoc')
        with mock.patch.object(CT, 'tasks_daemon_django_autostart',
                               side_effect=FileNotFoundError('python3')):
            with self.assertLogs(A.logger, level='ERROR'):
                A.autostart(sett)


if __name__ == '__main__':
    unittest.main()
