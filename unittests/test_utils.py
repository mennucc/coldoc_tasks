#!/usr/bin/env -S -- python3 -X tracemalloc

"""
run this as
$ python3 unittests/test_fork.py
or
$ python3 -m unittests unittests/test_fork.py
or
$ pytest-3 unittests/test_fork.py 
"""

import os, sys, io, unittest, tempfile, shutil, time, io
import functools, tempfile, threading, multiprocessing, logging, signal
from os.path import join as osjoin

import logging
logger = logging.getLogger(__name__)

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)

if __name__ == '__main__':
    if sourcedir not in sys.path:
        sys.path.insert(0, sourcedir)

import coldoc_tasks.task_utils as TU
import plain_config as SC

example_db = {
    'into': 123456,
    'floato' : 3.141,
    'stringo' : 'hello',
    'texto' : 'hi\n how are you\n',
    'byteo' : b'there',
    'bolleo1' : True,
    'nonno' : None,
}


exampleconfig = r"""
into/i=123456
nonne/r=None
# comment

floato/f=3.141
stringo=hello
texto/r='hi\n how are you\n'
byteo/32=ORUGK4TF
# final comment
"""

class TestUtils(unittest.TestCase):
    def test_config_wr(self):
        t = tempfile.NamedTemporaryFile(prefix='testo_')
        n = t.name
        SC.write_config(n, example_db)
        ndb, sdb = SC.read_config(n)
        self.assertEqual(example_db, ndb)

    def test_config_wr2(self):
        out = io.StringIO()
        SC.write_config(out, example_db)
        out.seek(0)
        ndb, sdb = SC.read_config(out)
        #print(out.getvalue())
        self.assertEqual(example_db, ndb)


    def test_config_rw(self):
        ndb, sdb = SC.read_config(io.StringIO(exampleconfig))
        #print(repr(ndb['texto']))
        out = io.StringIO()
        SC.write_config(out, ndb, sdb)
        out = out.getvalue()
        self.assertEqual(exampleconfig, out)


def _dummy_func_sleep_short():
    """Helper function for multiprocessing tests (must be at module level for pickling)"""
    time.sleep(0.1)

def _dummy_func_sleep_long():
    """Helper function for multiprocessing tests (must be at module level for pickling)"""
    time.sleep(0.2)

def _dummy_func_return_42():
    """Helper function for multiprocessing tests (must be at module level for pickling)"""
    time.sleep(0.1)
    return 42


class TestProcJoin(unittest.TestCase):
    """Test the proc_join function with different input types"""

    @classmethod
    def setUpClass(cls):
        """Set up multiprocessing to use 'fork' for these tests"""
        # Python 3.14 uses 'forkserver' by default, but we need 'fork' for these tests
        # Save the current context
        cls._original_start_method = multiprocessing.get_start_method(allow_none=True)
        try:
            multiprocessing.set_start_method('fork', force=True)
        except RuntimeError:
            pass  # Already set

    @classmethod
    def tearDownClass(cls):
        """Restore original multiprocessing start method"""
        if cls._original_start_method:
            try:
                multiprocessing.set_start_method(cls._original_start_method, force=True)
            except RuntimeError:
                pass

    def test_proc_join_not_a_child(self):
        " proc_join(pid) of a process that is not a child: no ChildProcessError (BUGS26 T17) "
        import subprocess
        # the shell exits at once: `sleep` is an orphan, not our child
        out = subprocess.run(['sh', '-c', 'sleep 0.6 >/dev/null 2>&1 & echo $!'],
                             capture_output=True, text=True, check=True).stdout
        pid = int(out.strip())
        t = time.time()
        TU.proc_join(pid)
        self.assertLess(time.time() - t, 2.4)

    def test_is_socket_in_use(self):
        " a stale socket is not in use, a listening one is (BUGS26 T17) "
        import socket, shutil
        d = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        try:
            path = os.path.join(d, 'sock')
            self.assertEqual(TU.is_socket_in_use(path), (False, None))
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            s.bind(path)
            s.listen(1)
            self.assertTrue(TU.is_socket_in_use(path)[0])
            s.close()
            # the file stays: a stale socket
            self.assertTrue(os.path.exists(path))
            self.assertFalse(TU.is_socket_in_use(path)[0])
        finally:
            shutil.rmtree(d, ignore_errors=True)

    def test_proc_join_with_process(self):
        """Test proc_join with a multiprocessing.Process object"""
        proc = multiprocessing.Process(target=_dummy_func_sleep_short)
        proc.start()
        # Wait a bit to ensure process starts
        time.sleep(0.05)
        # This should work - proc has a join method
        TU.proc_join(proc)
        self.assertFalse(proc.is_alive())

    def test_proc_join_with_process_method(self):
        """Test proc_join with proc.join (the method object)"""
        proc = multiprocessing.Process(target=_dummy_func_sleep_short)
        proc.start()
        # Wait a bit to ensure process starts
        time.sleep(0.05)

        # Capture log output to see what happens
        with self.assertLogs(TU.logger, level='WARNING') as cm:
            # Pass the method object instead of the process
            TU.proc_join(proc.join)

        # Should have logged a warning about not knowing how to wait
        self.assertTrue(any("Don't know how to wait" in msg for msg in cm.output))

        # Process should still be alive since proc_join didn't actually wait
        self.assertTrue(proc.is_alive())

        # Clean up by actually joining it
        proc.join()
        self.assertFalse(proc.is_alive())

    def test_proc_join_with_pool_result(self):
        """Test proc_join with a pool.ApplyResult object"""
        pool = multiprocessing.Pool(1)
        result = pool.apply_async(_dummy_func_return_42)

        # This should work - result has a wait method
        TU.proc_join(result)

        # Result should be ready
        self.assertTrue(result.ready())
        self.assertEqual(result.get(), 42)

        pool.close()
        pool.join()

    @unittest.skip("TODO: proc_join with PID needs investigation - WNOHANG behavior unclear")
    def test_proc_join_with_pid(self):
        """Test proc_join with a PID (integer)"""
        proc = multiprocessing.Process(target=_dummy_func_sleep_short)
        proc.start()
        pid = proc.pid

        # Wait for process to complete
        time.sleep(0.15)

        # This should work - proc_join handles integers as PIDs
        # Note: proc_join uses WNOHANG, so it does non-blocking waits
        TU.proc_join(pid)

        # Process should be done after the sleep
        self.assertFalse(proc.is_alive())

    def test_proc_join_with_bool(self):
        """Test proc_join with a boolean (should just warn)"""
        with self.assertLogs(TU.logger, level='WARNING') as cm:
            TU.proc_join(True)

        # Should have logged a warning about not knowing the process id
        self.assertTrue(any("Don't know the true process id" in msg for msg in cm.output))

class TestPythonInterpreter(unittest.TestCase):
    " BUGS26 T6 "

    def test_argument_and_environ(self):
        old = os.environ.pop('COLDOC_TASKS_PYTHON', None)
        try:
            self.assertEqual(TU.python_interpreter('/some/python'), '/some/python')
            os.environ['COLDOC_TASKS_PYTHON'] = '/other/python'
            self.assertEqual(TU.python_interpreter(), '/other/python')
            self.assertEqual(TU.python_interpreter('/some/python'), '/some/python')
        finally:
            os.environ.pop('COLDOC_TASKS_PYTHON', None)
            if old is not None:
                os.environ['COLDOC_TASKS_PYTHON'] = old

    def test_default_is_this_python(self):
        " the default runs the same python (version and environment) as this process "
        import subprocess
        old = os.environ.pop('COLDOC_TASKS_PYTHON', None)
        try:
            p = TU.python_interpreter()
        finally:
            if old is not None:
                os.environ['COLDOC_TASKS_PYTHON'] = old
        self.assertTrue(os.path.isabs(p), p)
        out = subprocess.run([p, '-c', 'import sys; print(sys.prefix, sys.version_info[:2])'],
                             capture_output=True, text=True, check=True).stdout.strip()
        self.assertEqual(out, '{} {}'.format(sys.prefix, sys.version_info[:2]))

try:
    import celery
except ImportError:
    celery = None

@unittest.skipIf(celery is None, "must install the `celery` library for this test")
class TestChooseFallback(unittest.TestCase):
    " if Celery cannot be used, choose_best_fork_class falls back (BUGS26 T18) "

    def test_missing_celeryconfig(self):
        import coldoc_tasks.celery_tasks as C
        cfg = '/nonexistent/celeryconfig.py'
        self.assertFalse(C.ping(cfg))
        fc = TU.choose_best_fork_class(celeryconfig=cfg, preferences=('celery', 'simple'))
        self.assertEqual(fc().fork_type, 'simple')

    def test_broker_down(self):
        import coldoc_tasks.celery_tasks as C
        with tempfile.TemporaryDirectory(prefix='test_utils_') as d:
            cfg = osjoin(d, 'celeryconfig.py')
            with open(osjoin(sourcedir, 'etc', 'celeryconfig.py')) as f:
                code = f.read()
            # a port where nobody listens
            code = code.replace('localhost:6379', '127.0.0.1:1')
            with open(cfg, 'w') as f:
                f.write(code)
            self.assertFalse(C.ping(cfg))
            fc = TU.choose_best_fork_class(celeryconfig=cfg, preferences=('celery', 'simple'))
            self.assertEqual(fc().fork_type, 'simple')

if __name__ == '__main__':
    #
    unittest.main()
