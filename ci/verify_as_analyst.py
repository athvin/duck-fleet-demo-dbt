"""Run the public verifier as a short-lived analyst on a disposable CI gateway."""
import os
import subprocess
import sys

from verify_demo import analyst


if __name__ == "__main__":
    with analyst() as token:
        subprocess.run(["./verify", *sys.argv[1:]], env={**os.environ, "DUCKFLEET_TOKEN": token}, check=True)
