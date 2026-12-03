"""File replacement durability for the existing Linux application data files."""
from pathlib import Path
import os
import tempfile


def sync_parent(path):
    if os.name == 'nt':
        return  # Directory fsync is POSIX-only; production runs in Linux.
    fd = os.open(str(Path(path).parent), os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)


def write_bytes(path, payload):
    path = Path(path)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.'+path.name+'-', delete=False) as f:
        temporary = Path(f.name)
        try:
            f.write(payload);f.flush();os.fsync(f.fileno())
        except BaseException:
            f.close();temporary.unlink(missing_ok=True);raise
    try:
        os.replace(temporary,path);sync_parent(path)
    finally:temporary.unlink(missing_ok=True)
