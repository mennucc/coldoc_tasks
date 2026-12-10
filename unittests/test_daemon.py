#!/usr/bin/env -S -- python3 -X tracemalloc

"""
run this as
$ python3 unittests/test_cli.py
or
$ python3 -m unittests unittests/test_cli.py
or
$ pytest-3 unittests/test_cli.py 
"""

import os, sys, io, unittest, tempfile, shutil, time, pickle
import functools, tempfile, threading, multiprocessing, logging, signal
from os.path import join as osjoin
import concurrent.futures

import logging
logger = logging.getLogger(__name__)

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)

if testdir not in sys.path:
    sys.path.insert(0, sourcedir)


if __name__ == '__main__':
    if sourcedir not in sys.path:
        sys.path.insert(0, sourcedir)

import coldoc_tasks.coldoc_tasks as CT
import coldoc_tasks.task_utils as TU
## currently unused
#import coldoc_tasks.simple_tasks
#import coldoc_tasks.wrap_lockfile as WL

from unittests.fakejobs import *

class TestDaemon(unittest.TestCase):
    #
    def test_daemon(self):
        with tempfile.NamedTemporaryFile(prefix='info_', delete=False) as t:
            info = t.name
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        self.assertTrue( info_ == info )
        self.assertTrue( proc )
        address, authkey, info_pid = CT.tasks_server_readinfo(info)[:3]
        real_pid = CT.server_pid(address, authkey)
        self.assertEqual(info_pid, real_pid)
        status =  CT.status(address, authkey)
        self.assertIsInstance(status, dict)
        #
        def noprint(*k, **v):
            pass
        #
        err = CT.test(address, authkey, print_=noprint)
        #
        CT.shutdown(address, authkey)
        TU.proc_join(proc)
        t.close()
        #print(t.name)
        os.unlink(info)
        #
        self.assertTrue(err == 0)





        
    def test_daemon_no_logfile(self):
        " the server starts also without a `logfile` (BUGS26 T13: NameError `io`) "
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        info = os.path.join(tmpdir, 'info')
        try:
            proc, info_ = CT.tasks_daemon_autostart(infofile=info)
            self.assertEqual(info_, info)
            self.assertTrue(proc, proc)
            address, authkey = CT.tasks_server_readinfo(info)[:2]
            self.assertTrue(CT.ping(address, authkey))
            CT.shutdown(address, authkey)
            TU.proc_join(proc)
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_send_message_partial_handshake(self):
        " the client reads the 5 bytes of the handshake also when they arrive in pieces (BUGS26 T2) "
        import socket, threading, struct
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        F = os.path.join(tmpdir, 'sock')
        auth = b'12345678'
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(F)
        srv.listen(1)
        def serve():
            conn, _ = srv.accept()
            with conn:
                for piece in (b'#AU', b'TH'):
                    conn.sendall(piece)
                    time.sleep(0.2)
                got = b''
                while len(got) < 8:
                    got += conn.recv(8 - len(got))
                for piece in (b'#H', b'ELO'):
                    conn.sendall(piece)
                    time.sleep(0.2)
                cmd = b''
                while len(cmd) < 5:
                    cmd += conn.recv(5 - len(cmd))
                conn.sendall(struct.pack('<B', 1))
                conn.sendall(b'#ACK ')
        t = threading.Thread(target=serve)
        t.start()
        try:
            send_message = getattr(CT, '__send_message')
            self.assertIs(send_message(b'#SENT', (F, auth), 5), True)
        finally:
            t.join(10)
            srv.close()
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_randgen(self):
        " keys and ids come from os.urandom; with a seed, reproducible (BUGS26 T12) "
        import random
        g = CT.RandGen()
        self.assertIsInstance(g.randomsource, random.SystemRandom)
        self.assertEqual(len(g.rand_bytes(8)), 8)
        self.assertEqual(len(g.rand_string(12)), 12)
        self.assertNotEqual(g.rand_bytes(16), g.rand_bytes(16))
        self.assertEqual(CT.RandGen(b'seed').rand_bytes(8), CT.RandGen(b'seed').rand_bytes(8))

    def test_run_server_actions_mismatch(self):
        " a mismatch between `actions` and the server is a RuntimeError, not a NameError (BUGS26 T12) "
        import multiprocessing.managers
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        old_actions, old_logger = CT.actions, CT.logger
        rets = []
        try:
            CT.actions = old_actions + ('nonexistent__',)
            # twice: the first server must not change the second (nor `SyncManager`)
            for j in range(2):
                rets.append(CT.run_server(os.path.join(tmpdir, 'sock%d' % j), b'12345678', None,
                                          tempdir=tmpdir))
        finally:
            CT.actions, CT.logger = old_actions, old_logger
            shutil.rmtree(tmpdir, ignore_errors=True)
        for ret in rets:
            self.assertFalse(ret['return_code'])
            self.assertEqual(ret['runtime_exception'],
                             repr(RuntimeError('Actions missing in server', {'nonexistent__'})))
        self.assertNotIn('run_cmd__', multiprocessing.managers.SyncManager._registry)

    def test_autostart_popen_fails_closes_files(self):
        " if Popen raises, the log file and devnull are closed (BUGS26 T7) "
        import gc, warnings
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        try:
            info = os.path.join(tmpdir, 'info')
            with warnings.catch_warnings(record=True) as w:
                warnings.simplefilter('always', ResourceWarning)
                ret = CT.tasks_daemon_autostart(infofile=info, logfile=os.path.join(tmpdir, 'log'),
                                                cwd=os.path.join(tmpdir, 'nonexistent'))
                self.assertIs(ret[0], False)
                self.assertIsInstance(ret[1], FileNotFoundError)
                del ret
                gc.collect()
            leaks = [str(j.message) for j in w if issubclass(j.category, ResourceWarning)]
            self.assertEqual(leaks, [])
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_fix_parameters_socket_in_tempdir(self):
        " a socket in `tempdir + 'b'` is not in `tempdir` (BUGS26 T14) "
        base = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        try:
            tempdir = os.path.join(base, 'a')
            other = os.path.join(base, 'ab')
            os.mkdir(tempdir); os.mkdir(other)
            for sock, same in ((os.path.join(tempdir, 'sock'), True),
                               (os.path.join(other, 'sock'), False)):
                r = CT._fix_parameters(None, sock, None, tempdir)
                self.assertEqual(r[3], tempdir)
                self.assertEqual(r[1] == sock, same, r[1])
                self.assertEqual(os.path.dirname(r[1]), tempdir)
        finally:
            shutil.rmtree(base, ignore_errors=True)

    def test_pythonpath_in_infofile(self):
        " the infofile stores `pythonpath` joined by os.pathsep (BUGS26 T14) "
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        info = os.path.join(tmpdir, 'info')
        pp = [os.path.join(tmpdir, 'p1'), os.path.join(tmpdir, 'p2')]
        for j in pp:
            os.mkdir(j)
        proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True, pythonpath=pp)
        try:
            self.assertTrue(proc)
            address, authkey, pid, other = CT.tasks_server_readinfo(info)
            self.assertEqual(other.get('pythonpath'), os.pathsep.join(pp))
        finally:
            if proc:
                address, authkey = CT.tasks_server_readinfo(info)[:2]
                CT.shutdown(address, authkey)
                TU.proc_join(proc)
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_cli_exit_code(self):
        " the console script `coldoc_tasks_cli` (`sys.exit(main())`): 0 on success, 1 on failure (BUGS26 T21) "
        import coldoc_tasks.coldoc_tasks_cli as CLI
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        info = os.path.join(tmpdir, 'info')
        proc = None
        try:
            self.assertEqual(CLI.main(['coldoc_tasks_cli', 'coldoc', 'ping', info]), 1)
            self.assertEqual(CLI.main(['coldoc_tasks_cli']), 1)
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
            self.assertTrue(proc, proc)
            self.assertEqual(CLI.main(['coldoc_tasks_cli', 'coldoc', 'ping', info]), 0)
        finally:
            if proc:
                CT.shutdown(*CT.tasks_server_readinfo(info)[:2])
                TU.proc_join(proc)
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_daemon_path_without_venv(self):
        " the server starts with the python of this process, not `python3` of PATH (BUGS26 T6) "
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        info = os.path.join(tmpdir, 'info')
        old = os.environ.get('PATH')
        # a PATH that leads to the system python, outside any virtualenv
        os.environ['PATH'] = os.pathsep.join(('/usr/bin', '/bin'))
        proc = None
        try:
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        finally:
            os.environ['PATH'] = old
        try:
            self.assertTrue(proc, proc)
            address, authkey = CT.tasks_server_readinfo(info)[:2]
            self.assertTrue(CT.ping(address, authkey))
        finally:
            if proc:
                CT.shutdown(*CT.tasks_server_readinfo(info)[:2])
                TU.proc_join(proc)
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_result_expiry(self):
        " a result never collected is discarded, and its job forgotten (BUGS26 T10) "
        tmpdir = tempfile.mkdtemp(prefix='coldoc_tasks_test_')
        info = os.path.join(tmpdir, 'info')
        old = os.environ.get('COLDOC_TASKS_RESULT_EXPIRY')
        os.environ['COLDOC_TASKS_RESULT_EXPIRY'] = '1'
        try:
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        finally:
            if old is None:
                del os.environ['COLDOC_TASKS_RESULT_EXPIRY']
            else:
                os.environ['COLDOC_TASKS_RESULT_EXPIRY'] = old
        try:
            self.assertTrue(proc, proc)
            address, authkey = CT.tasks_server_readinfo(info)[:2]
            # three jobs whose result nobody collects
            for j in range(3):
                f = CT.fork_class(address, authkey)
                f.run(str, j)
            self.assertEqual(len(CT.status(address, authkey)['processes']), 3)
            time.sleep(3)
            # a new job; the expired ones are forgotten
            f = CT.fork_class(address, authkey)
            f.run(str, 7)
            self.assertEqual(f.wait(timeout=10), '7')
            self.assertEqual(CT.status(address, authkey)['processes'], {})
        finally:
            if proc:
                CT.shutdown(*CT.tasks_server_readinfo(info)[:2])
                TU.proc_join(proc)
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_daemon_twice(self):
        with tempfile.NamedTemporaryFile(prefix='info_', delete=False) as t:
            info = t.name
            # start once, and stop
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        self.assertTrue( info_ == info )
        self.assertTrue( proc )
        address, authkey = CT.tasks_server_readinfo(info)[:2]
        ping1 = CT.ping(address, authkey)
        CT.shutdown(address, authkey)
        TU.proc_join(proc)
        # check that it is off
        ping2 = CT.ping(address, authkey, warn=False)
        # start again and stop again
        proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        self.assertTrue( info_ == info )
        self.assertTrue( proc )
        address2, authkey2 = CT.tasks_server_readinfo(info)[:2]
        self.assertTrue( address2 == address)
        self.assertTrue( authkey2 == authkey)
        ping3 = CT.ping(address, authkey)
        CT.shutdown(address, authkey)
        TU.proc_join(proc)
        ping4 = CT.ping(address, authkey)
        os.unlink(info)
        # asserts at the end
        self.assertTrue( ping1 )
        self.assertFalse( ping2 )
        self.assertTrue( ping3 )
        self.assertFalse( ping4 )



    def test_daemon_twice_lock(self):
      with tempfile.NamedTemporaryFile(prefix='info_', delete=True) as t:
        info = t.name
        # start
        def run1(l):
            log1 = tempfile.NamedTemporaryFile(prefix=l, delete=False)
            log_name = log1.name
            log1.close()
            proc1, info1 = CT.tasks_daemon_autostart(infofile=info, logfile=log_name)
            self.assertTrue( info1 == info )
            self.assertTrue( proc1 )
            address1, authkey1 = CT.tasks_server_readinfo(info)[:2]
            ping1 = CT.ping(address1, authkey1)
            self.assertTrue( ping1 )
            return log_name,proc1,info1,address1,authkey1,ping1
        
        with concurrent.futures.ThreadPoolExecutor() as executor:
            f1 = executor.submit(run1, 'log1')
            f2 = executor.submit(run1, 'log2')
            r1 = f1.result()
            r2 = f2.result()
            #print('=== r1',r1)
            #print('=== r2',r2)
        log1_name,proc1,info1,address1,authkey1,ping1 = r1
        log2_name,proc2,info2,address2,authkey2,ping2 = r2
        
        self.assertEqual( info2, info )
        self.assertEqual( info1, info )
        
        proc1pid =  getattr(proc1,'pid',proc1)
        proc2pid =  getattr(proc2,'pid',proc2)
        self.assertEqual( proc1pid, proc2pid )
        
        self.assertEqual(address1, address2)
        self.assertEqual(authkey1, authkey2)
        
        ## stop
        CT.shutdown(address1, authkey1)
        if not isinstance(proc1,int):
            # avoid an useless warning by joining the subprocess
            TU.proc_join(proc1)
        elif not isinstance(proc2,int):
            TU.proc_join(proc2)
        else:
            TU.proc_join(proc1pid)
        for log_name in (log1_name, log2_name):
            try:
                os.unlink(log_name)
            except FileNotFoundError:
                pass


        if 0:
            print('v'*30)
            with open(log1.name) as f1:
                print(f1.read())
            print('^'*30)
            log1.close()
            
            print('v'*30)
            with open(log2.name) as f2:
                print(f2.read())
            print('^'*30)
            log2.close()
    def test_status_reports_waiting_task(self):
        # test using direct plumbing calls
        direct=True
        #
        with  tempfile.NamedTemporaryFile(prefix='info_status_', delete=False) as info_file:
            info = info_file.name
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        self.assertEqual(info, info_)
        self.assertTrue(proc)
        address, authkey = CT.tasks_server_readinfo(info)[:2]
        tmpdir = tempfile.mkdtemp(prefix='status_tmp_')
        target = os.path.join(tmpdir, 'ready.txt')
        if direct:
            manager = CT.get_manager(address, authkey)
            proxy_id = manager.run_cmd__(wait_for_file, (target,), {'timeout': 10.0})
            task_id = proxy_id._getvalue()
            self.assertTrue(task_id)
        else:
            fork = CT.fork_class(address, authkey)
            fork.run(wait_for_file, target, timeout= 10.0)
            task_id = fork.task_id
        self.assertFalse(os.path.exists(target))
        time.sleep(0.1)
        status = CT.status(address, authkey)
        self.assertIn('processes', status)
        processes = status['processes']
        self.assertIn(task_id, processes)
        entry = processes[task_id]
        self.assertIn('socket', entry)
        # let the task finish by creating the file it is waiting for
        with open(target, 'w', encoding='utf-8') as handle:
            handle.write('go')
        if direct:
            result_proxy = manager.get_result_join__(task_id)
            result = result_proxy._getvalue()
            self.assertEqual(result[0], 0)
            self.assertEqual(result[1], target)
            # an unknown id: `(1, exception, traceback)` as everywhere else (BUGS26 T4)
            result = manager.get_result_join__(task_id)._getvalue()
            self.assertEqual(len(result), 3)
            self.assertEqual(result[0], 1)
            self.assertIsInstance(result[1], RuntimeError)
            self.assertIsInstance(result[2], list)
        else:
            fork.wait()
        #
        status = CT.status(address, authkey)
        processes = status['processes']
        self.assertEqual(processes,{})
        # 
        CT.shutdown(address, authkey)
        TU.proc_join(proc)
        info_file.close()
        os.unlink(info_file.name)
        shutil.rmtree(tmpdir)

    def test_pickled_fork_wait_lookup_error(self):
        with tempfile.NamedTemporaryFile(prefix='info_pickle_', delete=False) as info_file:
            info = info_file.name
            proc, info_ = CT.tasks_daemon_autostart(infofile=info, logfile=True)
        self.assertEqual(info, info_)
        address, authkey = CT.tasks_server_readinfo(info)[:2]
        fork = CT.fork_class(address, authkey)
        fork.run(fakesum, 1, 2, 3)
        fork_copy = pickle.loads(pickle.dumps(fork))
        result = fork.wait()
        self.assertEqual(result, 6)
        with self.assertRaises(CT.ColdocTasksProcessLookupError):
            fork_copy.wait()
        CT.shutdown(address, authkey)
        TU.proc_join(proc)
        os.unlink(info)


if __name__ == '__main__':
    unittest.main()
