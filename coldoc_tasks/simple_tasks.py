import sys, os, signal, tempfile, pickle, logging, functools, uuid, threading

logger = logging.getLogger(__name__)

from .task_utils import format_exception

############ class for forking

if (sys.platform != 'linux'):
    def waitstatus_to_exitcode(status):
        """Best-effort portable fallback translating wait status to an exit code."""
        # FIXME  find a viable alternative
        return 0
elif sys.version_info >= (3,9):
    from os import waitstatus_to_exitcode
else:
    def waitstatus_to_exitcode(status):
        """Translate a wait status into an exit code or signal number."""
        return os.WEXITSTATUS(status) if os.WIFEXITED(status) else \
               ( - os.WTERMSIG(status) if os.WIFSIGNALED(status) else None)

class fork_class_base(object):
    def __init__(self, use_fork = True):
        self.already_run = False
        self.already_wait = False
        self.use_fork_ = use_fork and self.can_fork()
        self.traceback_ = None
        self.exception_ = None
    #
    # must be defined in each class, as a static method
    #def can_fork(self):
    #        return self.can_fork_
    #
    @property
    def use_fork(self):
        return self.use_fork_
    @use_fork.setter
    def use_fork(self,v):
        assert self.already_run is False
        self.use_fork_ = v and self.can_fork()
    @property
    def traceback(self):
        "return the traceback of the exception of the job (if any), as a list of strings"
        return self.traceback_
    @property
    def exception(self):
        "return the exception raised by the job (if any)"
        return self.exception_

#####################################
class fork_class(fork_class_base):
    "class that runs a job in a forked subprocess, and returns results or raises exception"
    fork_type = 'simple'
    def __init__(self, use_fork = True, timeout=None, queue=None):
        super().__init__(use_fork = use_fork)
        self.__thread_lock = threading.Lock()
        self.tempfile_name = None
        self.__my_pid    = os.getpid()
        self.__other_pid = None
        self.__ret = (2 , RuntimeError('Program bug'), None)
        self.__signal = None
        self.__pickle_exception = None
        # __del__ methods may be run after modules are gc
        self.os_unlink = os.unlink
        #
        self.__timeout = timeout
    #
    @staticmethod
    def can_fork():
        # FIXME find a viable alternative
        return hasattr(os, 'fork')
    #
    @property
    def subprocess_pid(self):
        return  self.__other_pid
    #
    def kill(self, signal_ = signal.SIGTERM):
        if self.__other_pid and not self.already_wait:
            os.kill(self.__other_pid, signal_)
    #
    def terminate(self, signal_ = None):
        if signal_ is None:
            signal_  = getattr(signal, 'SIGKILL', signal.SIGTERM)
        if self.__other_pid and not self.already_wait:
            os.kill(self.__other_pid, signal_)
    #
    @property
    def task_id(self):
        return str(self.__other_pid)
    #
    def __getstate__(self):
        state = self.__dict__.copy()
        state.pop('_fork_class__thread_lock', None)
        return state
    #
    def __setstate__(self, state):
        self.__dict__.update(state)
        self.__thread_lock = threading.Lock()
    #
    def __run(self, cmd, *k, **v):
        assert self.already_run is False
        self.__cmd = cmd
        self.__k = k
        self.__v = v
        #
        if self.use_fork_:
            with tempfile.NamedTemporaryFile(mode='wb',prefix='forkret',delete=False) as _tempfile:
                self.tempfile_name = _tempfile.name
                pickle.dump((2,None), _tempfile)
            self.__other_pid = os.fork()
            if self.__other_pid == 0:
                # the child: whatever happens, it must end here, with `os._exit`;
                # if an exception left `run`, the child would go on running
                # the code of the caller (e.g. a copy of a web server process)
                try:
                    self.__other_pid = os.getpid()
                    logger.debug('class_fork.run , inside forked  newpid %r now starting %r , file %r .',
                                 self.__other_pid, self.__cmd, self.tempfile_name)
                    try:
                        ret = cmd(*k, **v)
                        ret = (0,ret, None)
                    except Exception as e:
                        ret = (1, e, format_exception(e))
                    except BaseException as e:
                        # e.g. SystemExit: it must not end the caller when re-raised by `wait`
                        ret = (1, RuntimeError('Job raised {!r}'.format(e)), format_exception(e))
                    try:
                        data = pickle.dumps(ret)
                    except Exception as e:
                        E = RuntimeError('Cannot pickle the result {!r} of the job: {!r}'.format(ret[1], e))
                        data = pickle.dumps((1, E, format_exception(e)))
                    with open(self.tempfile_name,'wb') as f:
                        f.write(data)
                except BaseException as e:
                    try:
                        logger.critical('class_fork.run , in forked pid %r: %r', os.getpid(), e)
                    except BaseException:
                        pass
                finally:
                    # do not delete the file (__del__ is not called)
                    os._exit(0)
            else:
                logger.debug('class_fork.run , forked oldpid %r to newpid %r to start %r file %r .',
                               self.__my_pid, self.__other_pid, self.__cmd, self.tempfile_name)
        else:
            try:
                self.__ret = (0, cmd(*k, **v), None)
            except Exception as e:
                self.__ret = (1, e, format_exception(e))
        self.already_run = True
    #
    def run(self, cmd, *k, **v):
        with self.__thread_lock:
            return self.__run(cmd, *k, **v)
    #
    def __wait(self, timeout=None, raise_exception=True):
        timeout = self.__timeout if timeout is None else timeout
        assert self.already_run is True
        if self.use_fork_ and not self.already_wait:
            a = [('fork_class, cmd {!r} pid {!r}.'.format(self.__cmd, self.__other_pid))]
            logger.debug('fork_class.wait,  my_pid %r waits for__other_pid %r, cmd %r , file %r .',
                         self.__my_pid, self.__other_pid, self.__cmd, self.tempfile_name)
            if timeout is not None:
                logger.warning('Timeout is not implemented in simple_tasks.fork_class')
            try:
                pid_, exitstatus_ = os.waitpid(self.__other_pid, 0)
                if pid_ != self.__other_pid:
                    logger.error('internal error lnkanla19')
                s = waitstatus_to_exitcode(exitstatus_)
            except ChildProcessError:
                logger.warning('Child %r has disappeared, unknown exit status', self.__other_pid)
                a.append('Child has disappeared, unknown exit status.')
                s = 0
            self.already_wait = True
            if s < 0:
                import signal
                self.__signal = sig = signal.Signals(-s)
                a.append('Got signal {!r}.'.format(sig))
                self.__ret = (2,  RuntimeError(' '.join(a)), None)
            else:
                try:
                    with open(self.tempfile_name,'rb') as f:
                        self.__ret = pickle.load(f)
                    self.os_unlink(self.tempfile_name)
                except Exception as E:
                    self.__pickle_exception = E
                    m = 'In pid {!r} cannot read exit status {!r} for pid {!r}: {}'.format(
                        self.__my_pid, self.tempfile_name, self.__other_pid, E)
                    a.append(m)
                    logger.warning(m)
                    self.__ret = (2 , None, None) # overwritten below
                if self.__ret[0] == 2:
                    a.append('Child did not terminate correctly (but no signal was detected), unknown exit status. ')
                    self.__ret = (2 , RuntimeError(' '.join(a)), None)
            #
            self.__del()
            #
            if len(a)>1:
                logger.error(' '.join(a))
        if self.__ret[0]:
            self.traceback_ = self.__ret[2]
            self.exception_ = self.__ret[1]
            if raise_exception:
                raise self.__ret[1]
        return self.__ret[1]
    def wait(self, *args, **kwargs):
        with self.__thread_lock:
            return self.__wait(*args, **kwargs)
    ## this is not __del__  
    def __del(self):
        logger.debug('fork_class.__del cmd %r __my_pid %r getpid %r , rm file %r .',
                       self.__cmd, self.__my_pid, os.getpid(), self.tempfile_name)
        if self.tempfile_name is not None:
            try:
                self.os_unlink(self.tempfile_name)
                self.tempfile_name = None
            except FileNotFoundError:
                pass


######################################
class nofork_class(fork_class_base):
    "class that runs a job as usual, and returns results or raises exception"
    fork_type = 'nofork'
    def __init__(self, use_fork = True, timeout=None, queue=None):
        super().__init__(use_fork = use_fork)
        self.__ret = (2 , RuntimeError('Program bug'), None)
        self.__pickle_exception = None
        self.__task_id = uuid.uuid4().hex
    #
    @staticmethod
    def can_fork():
        return False
    #
    @property
    def task_id(self):
        return self.__task_id
    #
    def run(self, cmd, *k, **v):
        assert self.already_run is False
        try:
            self.__ret = (0, cmd(*k, **v), None)
        except Exception as e:
            self.__ret = (1, e, format_exception(e))
        self.already_run = True
    def wait(self, timeout=None,  raise_exception=True):
        assert self.already_run is True
        if self.__ret[0] :
            self.traceback_ = self.__ret[2]
            self.exception_ = self.__ret[1]
            if raise_exception:
                raise self.__ret[1]
        return self.__ret[1]

########

def main(argv):
    if argv  and argv[0] == 'test':
        from task_utils import test_fork
        print('*' * 80)
        logger.setLevel(logging.INFO)
        ret = test_fork(fork_class)
        print('*' * 80)
        F = functools.partial(fork_class, use_fork = False)
        ret += test_fork(fork_class=F)
        print('*' * 80)
        sys.exit(1 if ret else 0)
    else:
        print(""" Commands:
{} test

""".format(sys.argv[0]))


if __name__ == '__main__':
    argv = sys.argv[1:]
    main(argv)
