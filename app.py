import base64, io, tarfile, pathlib, subprocess, sys, os
root = pathlib.Path(__file__).resolve().parent
with tarfile.open(fileobj=io.BytesIO(base64.b64decode((root / 'bundle.b64').read_text())), mode='r:xz') as archive:
    archive.extractall(root, filter='data')
subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-r', str(root / 'requirements.txt')])
os.execv(sys.executable, [sys.executable, str(root / 'app.py')])
