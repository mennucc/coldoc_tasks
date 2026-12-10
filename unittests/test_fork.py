#!/usr/bin/env -S -- python3 -X tracemalloc

"""
run this as
$ python3 unittests/test_fork.py
or
$ python3 -m unittests unittests/test_fork.py
or
$ pytest-3 unittests/test_fork.py 
"""

import os, sys, io, unittest, tempfile, shutil, time, traceback
import functools, tempfile, threading, multiprocessing, logging, signal
from os.path import join as osjoin

import logging
logger = logging.getLogger(__name__)

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)

if __name__ == '__main__':
    if sourcedir not in sys.path:
        sys.path.insert(0, sourcedir)

try:
    import celery
except ImportError:
    logger.error('Cannot import `celery`')
    celery = None

import coldoc_tasks.simple_tasks, coldoc_tasks.coldoc_tasks, coldoc_tasks.celery_tasks


from coldoc_tasks.task_utils import format_exception, __fork_reentrat_test as fork_reentrat_test
from coldoc_tasks.exceptions import ColdocTasksTimeoutError

from unittests.fakejobs import *

class Base(object):

    def test_fork_wrong_order(self):
        subproc = self.fork_class()
        with self.assertRaises(Exception):
            subproc.wait()

    def test_fork(self):
        subproc = self.fork_class()
        subproc.run(fakesum, 1, 2, 3)
        r = subproc.wait()
        self.assertEqual(r , 6)

    def test_fork_queue(self):
        subproc = self.fork_class(queue=True)
        subproc.run(fakesum, 1, 7, 3)
        r = subproc.wait()
        self.assertEqual(r , 11)
        self.assertTrue(subproc.exception is None)
        self.assertTrue(subproc.traceback is None)


    def test_fork_raises(self):
        subproc = self.fork_class()
        subproc.run(fakediv, 1, 0)
        ### no, this clears the traceback
        #with self.assertRaises(ZeroDivisionError) as cm:
        #    subproc.wait()
        #print('  CM   traceback',  traceback.format_exception(cm.exception))
        #
        try:
            r = subproc.wait()
        except ZeroDivisionError as exc:
            logger.debug('local  traceback %r', format_exception(exc))
        else:
            self.fail("ZeroDivisionError was not raised")
        logger.debug('remote traceback %r', subproc.traceback)
        self.assertIsInstance(subproc.exception, ZeroDivisionError)
        self.assertIsInstance(subproc.traceback, list)
 
    def test_fork_doesnt_raise(self):
        subproc = self.fork_class()
        subproc.run(fakediv, 1, 0)
        r = subproc.wait(raise_exception=False)
        self.assertIsInstance(subproc.exception, ZeroDivisionError)
        self.assertTrue(subproc.exception == r)
        self.assertIsInstance(subproc.traceback, list)

    def test_fork_partial(self):
        " a callable without __name__, e.g. functools.partial (BUGS26 T19) "
        subproc = self.fork_class()
        subproc.run(functools.partial(fakesum, 1, 2), 4)
        self.assertEqual(subproc.wait(), 7)

    def test_nofork(self):
        subproc = self.fork_class(use_fork=False)
        subproc.run(fakesum, 1, 2, 3)
        r = subproc.wait()
        self.assertEqual(r , 6)
        self.assertTrue(subproc.exception is None)
        self.assertTrue(subproc.traceback is None)

    def test_nofork_raises(self):
        subproc = self.fork_class(use_fork=False)
        subproc.run(fakediv, 1, 0)
        with self.assertRaises(ZeroDivisionError):
            r = subproc.wait()
        self.assertIsInstance(subproc.exception, ZeroDivisionError)
        self.assertIsInstance(subproc.traceback, list)

    def test_reentrant(self):
        N = 2
        D = 4
        ff = list(range(N))
        for j in range(N):
            with self.subTest(j=j):
                ff[j] = self.fork_class()
                ff[j].run(fork_reentrat_test, self.fork_class, D,  sleep = (0.2 if j else -1))
        #print("== waiting")
        for j in range(1,N):
            with self.subTest(j=j):
                r = None
                # job 1 starts `D` nested jobs, then sleeps 0.2 s: the timeout must
                # leave room for the starts, on a loaded machine too (BUGS26 T8)
                r = ff[j].wait(timeout = 5)
                self.assertEqual(r , 'happy')
        with self.subTest(j=0):
            with self.assertRaises(ValueError):
                r = ff[0].wait(timeout = 5)


class TestForkSimple(Base,unittest.TestCase):
    fork_class =  coldoc_tasks.simple_tasks.fork_class

    def _check_child_stays_in_job(self, job):
        " the forked child must end inside `run`, never go on running the code of the caller "
        tmpdir = tempfile.mkdtemp(prefix='test_fork_')
        marker = osjoin(tmpdir, 'escaped')
        me = os.getpid()
        try:
            f = self.fork_class()
            try:
                f.run(job)
            finally:
                if os.getpid() != me:
                    # we are the child, out of `run`: record it, and stop here
                    with open(marker, 'w') as m:
                        m.write('escaped\n')
                    os._exit(0)
            with self.assertRaises(Exception) as cm:
                f.wait()
            self.assertIsInstance(cm.exception, RuntimeError)
            self.assertFalse(os.path.exists(marker), 'the child went on running the code of the caller')
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_child_unpicklable_result(self):
        " BUGS26 T16 "
        self._check_child_stays_in_job(fake_unpicklable)

    def test_child_system_exit(self):
        " BUGS26 T16 "
        self._check_child_stays_in_job(fake_exit)

#class TestForkSimple_nofork(TestForkBase,unittest.TestCase):
#    fork_class =  functools.partial(coldoc_tasks.simple_tasks.fork_class, use_fork=False)

class TestForkNo(Base,unittest.TestCase):
    fork_class =  coldoc_tasks.simple_tasks.nofork_class


class TestForkColDoc(Base,unittest.TestCase):
    #
    @classmethod
    def setUpClass(cls):
        #
        cls.tempdir = T = tempfile.mkdtemp(prefix='test_fork_')
        logger.info('TestForkColDoc uses % r', T)
        cls.address = osjoin(T,'socket')
        cls.authkey = os.urandom(9)
        cls.logger = logging.getLogger('coldoc_tasks')
        cls.infofile = osjoin(T,'info')
        cls.logfile = tempfile.NamedTemporaryFile(prefix='coldoc_log_', delete=True, dir=T)
        #
        if 1: 
            cls.proc, info_ = coldoc_tasks.coldoc_tasks.tasks_daemon_autostart(cls.infofile,
                                                                               address=cls.address, authkey=cls.authkey,
                                                                    tempdir=cls.tempdir,
                                                                    logfile=cls.logfile.name,
                                                                    pythonpath=(sourcedir,testdir),
                                                                    )
            if not cls.proc:
                with open(cls.logfile.name) as logfile_fd:
                    logfile_content = logfile_fd.read()
                cls.logger.critical("could not start server! log follows \n" + ('v' * 70) +\
                                    logfile_content + '\n' +  ('^' * 70))
                raise Exception("could not start server")
        else:
            target = coldoc_tasks.coldoc_tasks.run_server
            cls.proc = multiprocessing.Process(target=target, args=(cls.address, cls.authkey,),
                                               kwargs={'tempdir':cls.tempdir})
            cls.proc.start()
            kwargs = coldoc_tasks.coldoc_tasks.server_wait(cls.address, cls.authkey, 2.0)
            ok = kwargs['return_code']
            if not ok:
                cls.logger.critical("could not start server")

    @property
    def fork_class(self, **v):
        return functools.partial(coldoc_tasks.coldoc_tasks.fork_class,
                                 address=self.address, authkey=self.authkey)

    @classmethod
    def tearDownClass(cls):
        # remove 
        coldoc_tasks.coldoc_tasks.shutdown(cls.address, cls.authkey)
        coldoc_tasks.task_utils.proc_join(cls.proc)
        cls.logfile.close()
        del cls.logfile
        shutil.rmtree(cls.tempdir)

    def test_timeout(self):
        f = self.fork_class()
        f.run(time.sleep, 3)
        with self.assertRaises(ColdocTasksTimeoutError):
            r = f.wait(timeout=1.)


    def test_wait_again_after_timeout(self):
        " after a timeout of `wait`, a later `wait` gets the result (BUGS26 T11) "
        f = self.fork_class()
        f.run(fakesum_sleep, 1, 2, 3, sleep=1.5)
        with self.assertRaises(ColdocTasksTimeoutError):
            f.wait(timeout=0.3)
        self.assertEqual(f.wait(timeout=10), 6)

    def test_unpicklable_result(self):
        " a result that cannot be pickled gives an error, not a hang (BUGS26 T16) "
        f = self.fork_class()
        f.run(fake_unpicklable)
        with self.assertRaises(RuntimeError):
            f.wait(timeout=10)

    def test_system_exit(self):
        " a job that raises SystemExit gives an error (BUGS26 T16) "
        f = self.fork_class()
        f.run(fake_exit)
        with self.assertRaises(RuntimeError):
            f.wait(timeout=10)

    def _job_socket(self, f):
        " the socket and auth of the job `f`, as the client gets them "
        manager = coldoc_tasks.coldoc_tasks.get_manager(self.address, self.authkey)
        return manager.get_wait_socket__(f.task_id)._getvalue()

    def test_job_socket_survives_bad_clients(self):
        " a client that leaves, or has a wrong auth, does not kill the result server of a job (BUGS26 T3) "
        import socket
        f = self.fork_class()
        f.run(fakesum, 1, 2, 3)
        F, auth = self._job_socket(f)
        # wait until the job is done and its socket server is accepting
        for j in range(100):
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                s.connect(F)
                s.settimeout(0.2)
                try:
                    if s.recv(5):
                        break
                except socket.timeout:
                    pass
        # a client that connects and leaves at once
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.connect(F)
        # a client with a wrong auth
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.connect(F)
            s.settimeout(5)
            self.assertEqual(s.recv(5), b'#AUTH')
            s.sendall(b'x' * 8)
            self.assertEqual(s.recv(5), b'#WRNG')
        self.assertEqual(f.wait(timeout=10), 6)

    def test_direct_run_cmd(self):
        manager = coldoc_tasks.coldoc_tasks.get_manager(self.address, self.authkey)
        id_ = coldoc_tasks.coldoc_tasks.run_cmd(manager, str, (344,), {})
        coldoc_tasks.coldoc_tasks.wait(id_, manager)
        r = coldoc_tasks.coldoc_tasks.get_result(id_, manager)
        self.assertEqual(r , (0, '344', None) )


class TestForkCelery(Base,unittest.TestCase):
    #
    def test_pickle_keeps_app(self):
        " pickling a fork_class built with `celery_app` only does not break it (BUGS26 T19) "
        import pickle
        app = coldoc_tasks.celery_tasks.get_client(self.celeryconfig)
        subproc = coldoc_tasks.celery_tasks.fork_class(celery_app=app)
        pickle.dumps(subproc)
        subproc.run(fakesum, 1, 2, 3)
        self.assertEqual(subproc.wait(), 6)
    #
    @unittest.skipIf(celery is None,
                     "must install the `celery` library for this test")
    @classmethod
    def setUpClass(cls):
        assert celery is not None
        cls.logger = logging.getLogger('celery_tasks')
        cls.logfile = tempfile.NamedTemporaryFile(prefix='celery_log_', delete=False)
        cls.celeryconfig = os.path.join(sourcedir,'etc','celeryconfig.py')
        cls.proc = coldoc_tasks.celery_tasks.tasks_daemon_autostart(cls.celeryconfig,
                                                                    logfile=cls.logfile.name,
                                                                    pythonpath=(sourcedir,testdir))
        if not cls.proc:
                with open(cls.logfile.name) as logfile_fd:
                    logfile_content = logfile_fd.read()
                cls.logger.critical("could not start server! log follows \n" + ('v' * 70) +\
                                    logfile_content + '\n' +  ('^' * 70))
                raise Exception("could not start Celery server")
            
    @property
    def fork_class(self, **v):
        return  functools.partial(coldoc_tasks.celery_tasks.fork_class,
                                  celeryconfig=self.celeryconfig)

    @classmethod
    def tearDownClass(cls):
        # remove
        coldoc_tasks.celery_tasks.shutdown(cls.celeryconfig)
        coldoc_tasks.task_utils.proc_join(cls.proc)
        cls.logfile.close()
        os.unlink(cls.logfile.name)

    def test_timeout(self):
        f = self.fork_class()
        f.run(time.sleep, 3)
        with self.assertRaises(ColdocTasksTimeoutError):
            r = f.wait(timeout=1.)

    test_wait_again_after_timeout = TestForkColDoc.test_wait_again_after_timeout


if __name__ == '__main__':
    #
    unittest.main()
