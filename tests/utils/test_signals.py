import subprocess
import sys
import textwrap

# Run in a child: the handlers are process-wide and pytest must keep its own.
SCRIPT = textwrap.dedent(
    """
    import os, signal
    from graphsenselib.utils import signals

    signals.install_sigterm_as_interrupt()

    def term():
        os.kill(os.getpid(), signal.SIGTERM)

    # outside a graceful section: unwinds like Ctrl-C, finally blocks run
    try:
        try:
            term()
        finally:
            print("cleanup ran")
    except KeyboardInterrupt:
        print("interrupted")

    # inside: only sets the flag, the loop stops at a safe spot
    with signals.graceful_ctlc_shutdown() as shutdown_initialized:
        term()
        print("flag", shutdown_initialized())

    # after leaving: the interrupt handler is back, not SIG_DFL
    print("restored", signal.getsignal(signal.SIGTERM) is signals._interrupt_on_sigterm)
    try:
        term()
    except KeyboardInterrupt:
        print("interrupted again")
    """
)


def test_sigterm_handling_around_graceful_sections():
    out = subprocess.run(
        [sys.executable, "-c", SCRIPT], capture_output=True, text=True, timeout=30
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.split("\n")[:-1] == [
        "cleanup ran",
        "interrupted",
        "flag True",
        "restored True",
        "interrupted again",
    ]


# Leaving `with Pool()` calls terminate(), which SIGTERMs workers still waiting
# for the task queue. With the inherited interrupt handler each printed a
# "KeyboardInterrupt: Received SIGTERM" traceback. Closing a fresh pool at once
# (a repo with no tagpacks) hits that window reliably enough to show it.
POOL_SCRIPT = textwrap.dedent(
    """
    import signal
    from multiprocessing import get_context
    from graphsenselib.utils import signals

    signals.install_sigterm_as_interrupt()

    exitcodes = set()
    for _ in range(40):
        pool = get_context("fork").Pool(processes=6)
        workers = list(pool._pool)
        pool.terminate()
        pool.join()
        exitcodes.update(w.exitcode for w in workers)
    # SIG_DFL: -SIGTERM (or 0 if it got the sentinel first); 1: the traceback
    print("exit 1" if 1 in exitcodes else "no exit 1")
    print(signal.getsignal(signal.SIGTERM) is signals._interrupt_on_sigterm)
    """
)


def test_forked_pool_workers_die_quietly_on_terminate():
    out = subprocess.run(
        [sys.executable, "-c", POOL_SCRIPT], capture_output=True, text=True, timeout=120
    )
    assert out.returncode == 0, out.stderr
    assert "Received SIGTERM" not in out.stderr, out.stderr
    assert "Traceback" not in out.stderr, out.stderr
    assert out.stdout.split("\n")[:-1] == ["no exit 1", "True"]
