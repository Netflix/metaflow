import sys
import os
import signal
import traceback
from itertools import islice
from tempfile import NamedTemporaryFile
import time
import metaflow.tracing as tracing

from typing import (
    Any,
    Callable,
    Iterable,
    Iterator,
    List,
    Optional,
    NoReturn,
    Tuple,
    TypeVar,
    Union,
)

try:
    # Python 2
    import cPickle as pickle
except:
    # Python 3
    import pickle

# This module reimplements select functions from the standard
# Python multiprocessing module.
#
# Three reasons why:
#
# 1) Multiprocessing has open bugs, e.g. https://bugs.python.org/issue29759
# 2) Work around limits, like the 32MB object limit in Queue, without
#    introducing an external dependency like joblib.
# 3) Supports closures and lambdas in contrast to multiprocessing.


class MulticoreException(Exception):
    pass


_A = TypeVar("_A")
_R = TypeVar("_R")

# How long to wait for a child to exit after SIGTERM before sending SIGKILL.
_TERMINATE_GRACE_SECONDS = 1.0


def _remove_quietly(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def _reap(pid: int, block: bool) -> bool:
    # Returns True once the child is gone (reaped or already reaped elsewhere).
    try:
        done, _ = os.waitpid(pid, 0 if block else os.WNOHANG)
    except ChildProcessError:
        return True
    return bool(done)


def _terminate_children(children: List[Tuple[int, str]]) -> None:
    """
    Stop and reap every child in `children` ((pid, output_file) pairs) and
    remove its temporary result file. The results of these children are no
    longer wanted, so they are terminated rather than waited for.
    """
    for pid, _ in children:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass  # already exited (it is reaped below)

    deadline = time.time() + _TERMINATE_GRACE_SECONDS
    remaining = [pid for pid, _ in children]
    while remaining and time.time() < deadline:
        remaining = [pid for pid in remaining if not _reap(pid, block=False)]
        if remaining:
            time.sleep(0.01)

    # Anything that ignored SIGTERM (or installed a handler that did not exit)
    # gets SIGKILL, which cannot be caught.
    for pid in remaining:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
        _reap(pid, block=True)

    for _, output_file in children:
        _remove_quietly(output_file)


def _spawn(
    func: Callable[[_A], _R], arg: _A, dir: Optional[str]
) -> Union[Tuple[int, str], NoReturn]:
    with NamedTemporaryFile(prefix="parallel_map_", dir=dir, delete=False) as tmpfile:
        output_file = tmpfile.name

    # Make sure stdout and stderr are flushed before forking,
    # or else we may print multiple copies of the same output
    sys.stderr.flush()
    sys.stdout.flush()
    try:
        pid = os.fork()
    except BaseException:
        _remove_quietly(output_file)
        raise
    if pid:
        return pid, output_file
    else:
        with tracing.post_fork():
            try:
                exit_code = 1
                ret = func(arg)
                with open(output_file, "wb") as f:
                    pickle.dump(ret, f, protocol=pickle.HIGHEST_PROTOCOL)
                exit_code = 0
            except:
                # we must not let any exceptions escape this function
                # which might trigger unintended side-effects
                traceback.print_exc()
            finally:
                sys.stderr.flush()
                sys.stdout.flush()
                # we can't use sys.exit(0) here since it raises SystemExit
                # that may have unintended side-effects (e.g. triggering
                # finally blocks).
                os._exit(exit_code)


def parallel_imap_unordered(
    func: Callable[[_A], _R],
    iterable: Iterable[_A],
    max_parallel: Optional[int] = None,
    dir: Optional[str] = None,
) -> Iterator[_R]:
    """
    Parallelizes execution of a function using multiprocessing. The result
    order is not guaranteed.

    Parameters
    ----------
    func : Callable[[Any], Any]
        Function taking a single argument and returning a result
    iterable : Iterable[Any]
        Iterable over arguments to pass to fun
    max_parallel int, optional, default None
        Maximum parallelism. If not specified, it uses the number of CPUs
    dir : str, optional, default None
        If specified, it's the directory where temporary files are created

    Yields
    ------
    Any
        One result from calling func on one argument
    """
    if max_parallel is None:
        # Lazy import to save on startup time for metaflow as a whole
        from multiprocessing import cpu_count

        max_parallel = cpu_count()

    args_iter = iter(iterable)
    # (pid, output_file) of every child that has been started and not yet
    # collected. Kept up to date so that the `finally` below can always clean
    # up exactly the children that are still outstanding.
    pids: List[Tuple[int, str]] = []

    try:
        for arg in islice(args_iter, max_parallel):
            pids.append(_spawn(func, arg, dir))

        while pids:
            for idx, pid_info in enumerate(pids):
                pid, output_file = pid_info
                pid, exit_code = os.waitpid(pid, os.WNOHANG)
                if pid:
                    pids.pop(idx)
                    break
            else:
                time.sleep(0.1)  # Wait a bit before re-checking
                continue

            # The child has been reaped, so it is no longer in `pids`; its
            # result file must be removed here, whether or not it holds a result.
            try:
                if exit_code:
                    raise MulticoreException("Child failed")
                with open(output_file, "rb") as f:
                    result = pickle.load(f)
            finally:
                _remove_quietly(output_file)

            yield result

            arg = list(islice(args_iter, 1))
            if arg:
                pids.insert(0, _spawn(func, arg[0], dir))
    finally:
        # Reached on normal completion (pids is empty, nothing to do), when a
        # child fails, when the consumer closes or garbage-collects the
        # generator, and on KeyboardInterrupt: stop and reap whatever is still
        # running and remove its temporary file.
        if pids:
            _terminate_children(pids)


def parallel_map(
    func: Callable[[_A], _R],
    iterable: Iterable[_A],
    max_parallel: Optional[int] = None,
    dir: Optional[str] = None,
) -> List[_R]:
    """
    Parallelizes execution of a function using multiprocessing. The result
    order is that of the arguments in `iterable`.

    Parameters
    ----------
    func : Callable[[Any], Any]
        Function taking a single argument and returning a result
    iterable : Iterable[Any]
        Iterable over arguments to pass to fun
    max_parallel int, optional, default None
        Maximum parallelism. If not specified, it uses the number of CPUs
    dir : str, optional, default None
        If specified, it's the directory where temporary files are created

    Returns
    -------
    List[Any]
        Results. The items in the list are in the same order as the items
        in `iterable`.
    """

    def wrapper(arg_with_idx):
        idx, arg = arg_with_idx
        return idx, func(arg)

    res = parallel_imap_unordered(
        wrapper, enumerate(iterable), max_parallel=max_parallel, dir=dir
    )
    return [r for _, r in sorted(res)]
