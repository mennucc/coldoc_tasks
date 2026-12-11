#!/usr/bin/env python3

"""
The self test `task_utils.test_fork` (run by `coldoc_tasks_cli coldoc test`)
must give the jobs enough time on a slow machine.

run this as
$ python3 unittests/test_fork_slow.py
"""

import os, sys, unittest

testdir = os.path.dirname(os.path.realpath(__file__))
sourcedir = os.path.dirname(testdir)
if sourcedir not in sys.path:
    sys.path.insert(0, sourcedir)

import coldoc_tasks.simple_tasks
import coldoc_tasks.task_utils as TU

# the timeouts passed to `wait()`
timeouts = []


class recording_fork_class(coldoc_tasks.simple_tasks.nofork_class):
    " runs the jobs in this process, and records the timeouts of `wait()` "
    def wait(self, timeout=None, raise_exception=True):
        timeouts.append(timeout)
        return super().wait(timeout=timeout, raise_exception=raise_exception)


class TestForkSlow(unittest.TestCase):

    def test_self_test_timeouts(self):
        # on the server the self-locking test (2 chains of 4 nested forks)
        # gave ColdocTasksTimeoutError: it waited 0.3 seconds for each chain,
        # and 1 second inside the chain that raises
        del timeouts[:]
        out = []
        ret = TU.test_fork(recording_fork_class, print_=out.append)
        self.assertEqual(ret, 0, '\n'.join(map(str, out)))
        given = [t for t in timeouts if t is not None]
        self.assertTrue(given, 'the self-locking test was not run')
        self.assertGreaterEqual(min(given), 10, 'timeouts %r' % sorted(set(given)))


if __name__ == '__main__':
    unittest.main()
