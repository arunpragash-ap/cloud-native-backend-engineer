import sys
from urllib.request import urlopen

if __name__ == "__main__":
    path = sys.argv[2] if len(sys.argv) > 2 else "/healthz"
    with urlopen(f"http://127.0.0.1:{int(sys.argv[1])}{path}", timeout=2):
        pass
