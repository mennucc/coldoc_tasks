ColDoc Task server
==================

This package implements a simple task server,
that can run jobs in background.

It is used in the
[ColDoc project](https://mennucc.github.io/ColDoc_project).

It is a simpler alternative to fancier solutions, such as
[Celery](https://docs.celeryq.dev/en/stable/).

At the same time, this package contains a wrapper, so that
the code using this package can be switched to using *Celery* if later needed.
(In a sense, this package can be seen as a gentle way of using  *Celery*)

The code can be easily integrated in a Django portal.

Code
====

The code is open source,
[it is available at GitHub.](https://github.com/mennucc/coldoc_tasks)

The current version of the code is `0.2`.

Authors
-------

This software is Copyright 2023-25
[Andrea C. G. Mennucci](https://www.sns.it/it/persona/andrea-carlo-giuseppe-mennucci)

License
-------

See file `LICENSE.txt` in the code distribution

Tests
-----

The code is tested
[using  *GitHub actions*](https://github.com/mennucc/coldoc_tasks/actions/workflows/test.yaml)
inside an Ubuntu environment, for Python 3.9 up to 3.14.

![Test results](https://github.com/mennucc/coldoc_tasks/actions/workflows/test.yaml/badge.svg)


Usage
=====

Dependencies
------------

This package requires:

- `plain-config` - for configuration file handling (automatically installed from GitHub)

Optional dependencies:

- `lockfile` and `psutil` - if installed, will be used to enhance some parts
- `celery[redis]` - if you wish to use Celery servers

Starting the server
-------------------

The command to start the server has synopsis

    coldoc_tasks_cli coldoc start infofile socket [authkey]

for example

    coldoc_tasks_cli coldoc start /tmp/info1 /tmp/sock1

To start a celery server, you can use

    coldoc_tasks_cli celery daemon celeryconfig.py 

There is an example *etc/celeryconfig.py* in source code of
the package, that uses the *redis* server.
In Ubuntu/Debian machines the redis server can be installed by

    sudo apt install redis

moreover, you need the *celery* python package, that can be installed by

    pip install 'celery[redis]'

For Django projects, there is a provision for autostarting the server,
read below.

Scheduling tasks
----------------

A task is scheduled using the

    fork_class

you need an instance,

    f=fork_class()

then you schedule the the command using

    f.run(cmd, ....)

with the function in `cmd` and all its arguments following; then you call

    ret=f.wait()

to wait for the result; this accepts two options: `timeout` (in seconds) and `raise_exception`.
If the *cmd* raised an exception, `ret=f.wait()` will raise the same exception,
unless the option`raise_exception=False` is given;
if `timeout` occours, `ColdocTasksTimeoutError` is raised; if the subprocess has disappeared,
`ColdocTasksProcessLookupError` is raised.

If the option `raise_exception=False` is given then, in case of exception while running *cmd*,
the exception object will be returned, but not raised.

In any cases, after `f.wait` has returned,
`f.exception` will contain the exception (if any) raised by the command *cmd*,
and `f.traceback` will return the traceback, as a list of strings.

Note that `f.traceback` is the original traceback as occurred when the program ran (usually in a subprocess), whereas the
traceback in the exception may refer to the stack as when the exception was re-raised.

Instances of `fork_class` are thread-safe: the public `run()`/`wait()` calls
serialize their critical sections, so parallel threads may reuse the same
instance without corrupting its state.  The class can be pickled as well; the
locking primitives are dropped when serializing and recreated when the object is
unpickled.  Because of that, an unpickled copy no longer shares the original
lock, so invoking both the original and the copy concurrently can race—treat
each unpickled instance as independent.

Task servers
------------

There are four implementations of fork classes:

- `celery` uses the Celery server
- `coldoc` uses the server implemented in this package
- `simple` uses `os.fork`
- `nofork` does not fork

An additional `multiproc` implementation exists for development experiments (see
`coldoc_tasks/multiproc_tasks.py`): it is shipped with the package, but it is
experimental and not chosen by `choose_best_fork_class`.

The above name can be retrieved also from `fork_class.fork_type`.

Task identifiers
----------------

Each implementation of `fork_class` exposes a read-only `task_id` property that
identifies the scheduled job:

- `coldoc`: returns the server-provided identifier (matching what `status`
  reports under `processes`).
- `celery`: returns the Celery `AsyncResult.id` for the queued task (or `None`
  when running inline without Celery).
- `simple`: returns the PID of the forked child as a string.
- `nofork`: generates an in-memory UUID so even inline jobs can be tracked.
- `multiproc`: mirrors the `simple` behavior, exposing the PID of the spawned
  `multiprocessing.Process`.

The value is intended for diagnostics (e.g., matching `status` output) and may
be reused when correlating logs.

Results never collected
-----------------------

In the `coldoc` server, the result of a job waits for a `wait()` that collects it.
If nobody collects it for 24 hours, it is discarded, and the job is forgotten
by the server. The delay (in seconds) can be changed with the environment
variable `COLDOC_TASKS_RESULT_EXPIRY`, set when the server is started.

At any time,

    fork_class = coldoc_tasks.task_utils.choose_best_fork_class(infofile=None, celeryconfig=None, preferences=('celery','coldoc','simple'))

will return the first working class in the list `preferences` (or the *nofork* class, if none are found);
where `infofile` is the path to the info file (for the internal server), and
`celeryconfig` is the path to the Celery `celeryconfig.py` file (that was `etc/celeryconfig.py`  in the above example)

Queue
-----

You can use use

    f=fork_class(queue=myqueue)

to queue a job in the queue named `myqueue` ( `True` being the default queue);
note that this is currently meaningful only for the `coldoc` type of `fork_class`.

Further commands
----------------

The method

    f.terminate()

will terminate a running job (this is not available in the `nofork` class).

Each `fork_class` accepts the parameter `use_fork=False` ; this is useful to simplify
the code flow, when forking is not needed.

    def cmd(arg):
        pass # do something useful
    # list of arguments
    a = [1, 3, 4, 5, 6, 99]
    # list of jobs
    ff = [None] * len(a)
    # schedule
    for idx, arg in enumerate(a):
        # if there is only one job, no need to fork
        ff[idx] = fork_class(use_fork=(len(a) > 1))
        ff[idx].run(cmd, arg)
    # get results
    for job in ff:
        job.wait()


Django
======

settings
--------

Integration with Django is thru these variables in the _setting.py_ file

- `COLDOC_TASKS_INFOFILE`  
   the path to the file where the information about the task server are stored.
   If absent, a temporary file is used.

- `COLDOC_TASKS_SOCKET`  
  the path of the socket (used to communicate with the server);
  (used when the server is autostarted).
  If absent, a temporary file is used.

- `COLDOC_TASKS_TEMPDIR`  
  the directory where the server creates its temporary directory
  (with the socket, if `COLDOC_TASKS_SOCKET` is not set);
  it must be writable by the user running the server.
  If absent, the system temporary directory is used (`/tmp`):
  see below, for Apache, why this may be a problem.

- `COLDOC_TASKS_PASSWORD`  
  the password used to secure communications (used when the server is autostarted);
  if absent, a random password will be generated.

- `COLDOC_TASKS_CELERYCONFIG`  
  if you use Celery, you must tell where the `celeryconfig.py` file is.

- `COLDOC_TASKS_AUTOSTART`  
  comma separated list of servers to autostart, choosing between
  `celery` and `coldoc`; note that this is not enough,  read below.

- `COLDOC_TASKS_LOGFILE`  
  optional path for a logfile for the autostarted server.

- `COLDOC_TASKS_CELERY_LOGFILE`  
  optional path for a logfile for the autostarted Celery server.

- `COLDOC_TASKS_COLDOC_LOGFILE`  
  optional path for a logfile for the autostarted coldoc task server.

- `COLDOC_TASKS_PYTHONPATH`  
  Store here the base path where your django code resides; usually it is ennough to set it to  
  `COLDOC_TASKS_PYTHONPATH = BASE_DIR`  
  in a standard `settings.py`. Without this, the server will not find your code.

- `COLDOC_TASKS_PYTHON`  
  optional path of the python interpreter that runs the autostarted servers;
  the environment variable with the same name has the same effect.
  If absent, the python of the environment of the Django process
  (`sys.prefix`, e.g. the virtualenv) is used, not `python3` from the `PATH`,
  that may be outside the virtualenv.



starting the server
-------------------

The command to start the server has synopsis

    coldoc_tasks_cli coldoc django_start

getting this to work properly requires that `PYTHONPATH`
be set to the root of the Django code.

Another way to start the server in django is

    manage.py coldoc_tasks --coldoc-site-root SITE --subcmd start

autostarting
------------

You need to flag  any code path where the server should be autostarted,
using an environment variable.
This is to avoid unnnecessary (and recursive) server autostarting.

To this end, you should add

    os.environ['COLDOC_TASKS_AUTOSTART'] = 'all'

in certain files, such as  `wsgi.py`.

In `manage.py` you may add (in the `main` function)

    if (len(sys.argv)>1 and sys.argv[1] in ('runserver',)):
      os.environ['COLDOC_TASKS_AUTOSTART'] = 'all'

so that the *task server* is only started when `manage.py` is starting the Django portal.

Instead of `all`, you can specify a restricted set of servers, with the same syntax as the
setting `COLDOC_TASKS_AUTOSTART`.

A server will be started only if

- it is in the list specified in `settings.COLDOC_TASKS_AUTOSTART` , and

- it is in the list specified in the env variable `COLDOC_TASKS_AUTOSTART` , and

- it cannot be pinged.

The autostarted server is a child of the web server: when the web server is
stopped, it may be killed too. With Apache under systemd, it lives in the
cgroup of `apache2.service`, and stopping or restarting Apache kills it
(with `KillMode=mixed`, the Debian default, by `SIGKILL`: no cleanup, the
running jobs are lost). Detaching it (`setsid`, double fork) does not help:
systemd kills the processes of the cgroup, not the children. To avoid this,
run the server as a service of its own, see below.

running the server as a systemd service
---------------------------------------

The file `etc/coldoc_tasks.service` is an example systemd unit, that runs

    coldoc_tasks_cli coldoc django_start

in the foreground, as the user of the web application. Copy it to
`/etc/systemd/system/`, adapt paths and user, then

    systemctl daemon-reload
    systemctl enable --now coldoc_tasks.service

In the Django settings:

- set `COLDOC_TASKS_AUTOSTART = ''`: otherwise, while the service is down or
  restarting, the web server would start a server of its own, which holds
  the lock of the infofile and blocks the service;

- put the socket outside `/tmp`, with `COLDOC_TASKS_TEMPDIR` (or
  `COLDOC_TASKS_SOCKET`): Apache in Debian runs with `PrivateTmp=yes`, so
  its `/tmp` is not the `/tmp` of the service, nor of a shell; with the
  socket in Apache's private `/tmp`, even `coldoc_tasks_cli coldoc ping INFOFILE`
  from a shell fails with `FileNotFoundError`. A directory such as
  `SITE/run/tmp`, owned by the user of the web application, works for all.
  Note: the temporary directory recorded in an existing infofile is reused
  as long as it exists (and belongs to the user), so a new
  `COLDOC_TASKS_TEMPDIR` takes effect when that one is gone (for Apache:
  its private `/tmp` is recreated at each start).

The unit sets `KillSignal=SIGINT`: on `SIGINT` the server joins the running
jobs (1 second each, then they are terminated) and clears its pid in the
infofile. Since 2026-12 the server does the same on `SIGTERM` (the default of
`kill` and of systemd); older versions die without cleanup, hence the
`KillSignal=SIGINT`. The jobs forked from the server still die on `SIGTERM`.

When the code of the portal is upgraded, restart the service too: the jobs
are forks of the server, and run the code that the server loaded.
The web application notices a server started (or restarted) later: the
`fork_class` chooser (`choose_best_fork_class`) checks again the servers
every 2 minutes, and when the infofile changes.

examples
--------

To hook Django to an already running server, just set

    COLDOC_TASKS_INFOFILE="/path/to/infofile"

To start a server, set

    COLDOC_TASKS_PYTHONPATH=BASE_DIR
    COLDOC_TASKS_AUTOSTART="coldoc"

and set the environment variable as explained above
(if password is not set, a random one will be generated).

If you add

    COLDOC_TASKS_INFOFILE="/path/to/infofile"
    COLDOC_TASKS_SOCKET="/path/to/socket"

then you can control where those elements will be saved,
 otherwise they will go in temporary directory.
Note that the *infofile* will be overwritten at each restart
(to include extra informations, such as the server process pid)

To hook Django to an already running Celery server, just set

    COLDOC_TASKS_CELERYCONFIG="/path/to/celeryconfig.py"

To start a server, set

    COLDOC_TASKS_CELERYCONFIG="/path/to/celeryconfig.py"
    COLDOC_TASKS_PYTHONPATH=BASE_DIR
    COLDOC_TASKS_AUTOSTART="celery"

Note that the *celeryconfig* is never overwritten.

You can also autostart both kind of server, using

    COLDOC_TASKS_AUTOSTART="celery,coldoc"

Developing
==========

To work on the code, you need to set up submodules, using:

    git submodule init
    git submodule update


If you wish to help in developing, please

    pip -r requirements-test.txt
    git config --local core.hooksPath .githooks/

so that each commit is pre tested.

Acknowledgements
================

The principal author has used the Python code editor "wing" by
[Wingware](http://wingware.com/)
to develop this project.

[Claude Code](https://claude.ai/claude-code) by
[Anthropic](https://www.anthropic.com/) and Codex (OpenAI) was used
to debug and enhance this package.
