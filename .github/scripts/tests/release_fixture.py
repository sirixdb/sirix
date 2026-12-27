"""Runs a release script so that no process it started can outlive the test."""
import subprocess
import time


def survivors(session):
    return subprocess.run(['pgrep', '--session', str(session), '--list-full'], capture_output=True, text=True,
                          check=False).stdout


def survivors_after(session, seconds):
    """What still runs in the session after at most the given time.

    A killed process is listed until its new parent has reaped it, so one look is not enough.
    """
    deadline = time.monotonic() + seconds
    left = survivors(session)
    while left and time.monotonic() < deadline:
        time.sleep(0.05)
        left = survivors(session)
    return left


def run_alone(command, environment, timeout=120):
    """Run the command in its own session and return its result and what was still running after it.

    The caller asserts that nothing was. Leftovers are killed either way, also when the command
    itself hangs or the test is interrupted.
    """
    with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, env=environment, start_new_session=True) as process:
        try:
            out, err = process.communicate(timeout=timeout)
            left = survivors_after(process.pid, 2)
        finally:
            subprocess.run(['pkill', '-KILL', '--session', str(process.pid)], check=False)
            survivors_after(process.pid, 10)
    return subprocess.CompletedProcess(command, process.returncode, out, err), left
