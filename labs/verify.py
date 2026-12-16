import subprocess
import sys
from pathlib import Path


root = Path(__file__).resolve().parent.parent
for suite in ('labs/game', 'labs/pay', 'tests'):
    subprocess.run([sys.executable, '-m', 'unittest', 'discover', '-s', suite, '-v'], cwd=root, check=True)
