import subprocess
import sys


def test_ac101() -> None:
    assert sys.version_info[:2] == (3, 14)
    assert (
        subprocess.check_output(["queuecumber", "--version"]).strip()
        == b"queuecumber 0.1.0"
    )
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
def guard(event, args):
    if event in ('socket.connect', 'subprocess.Popen', 'os.fork'):
        raise AssertionError(event)
sys.addaudithook(guard)
import queuecumber
""",
        ],
        check=True,
    )
