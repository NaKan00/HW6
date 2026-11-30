import sys
from urllib.request import ProxyHandler, build_opener

if __name__ == "__main__":
    with build_opener(ProxyHandler({})).open(f"http://127.0.0.1:{int(sys.argv[1])}/health", timeout=7):
        pass
