import argparse
import hashlib
from pathlib import Path
import sys


def sha256(path: Path, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open('rb') as f:
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            h.update(data)
    return h.hexdigest()


def main() -> int:
    p = argparse.ArgumentParser(description="Verify downloaded file matches the client source")
    p.add_argument('--client-id', default='restaurant1', help='Client ID (for downloads/<client>_report.zip)')
    p.add_argument('--source', default='data/report.zip', help='Path to source file on client machine')
    p.add_argument('--dest-dir', default='downloads', help='Directory where server saved files')
    args = p.parse_args()

    src = Path(args.source)
    dst = Path(args.dest_dir) / f"{args.client_id}_report.zip"

    if not src.exists():
        print(f"Source file missing: {src}")
        return 1
    if not dst.exists():
        print(f"Downloaded file missing: {dst}")
        return 1

    src_size = src.stat().st_size
    dst_size = dst.stat().st_size
    print(f"Source:     {src} ({src_size} bytes)")
    print(f"Downloaded: {dst} ({dst_size} bytes)")

    src_hash = sha256(src)
    dst_hash = sha256(dst)
    print(f"SHA256 src: {src_hash}")
    print(f"SHA256 dst: {dst_hash}")

    if src_hash == dst_hash:
        print("OK: hashes match")
        return 0
    else:
        print("MISMATCH: hashes differ")
        return 2


if __name__ == '__main__':
    sys.exit(main())

