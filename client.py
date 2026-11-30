"""Inventory client: reads from either replica, writes to the Primary.

Usage:
  python3 client.py read primary
  python3 client.py read secondary
  python3 client.py write 9
  python3 client.py pause | resume | status
"""

import json
import sys
import urllib.request

REPLICAS = {
    "primary": "http://127.0.0.1:8001",
    "secondary": "http://127.0.0.1:8002",
}


def _call(url, method="GET", payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=3) as resp:
        return json.loads(resp.read())


def read(replica):
    """Read stock from 'primary' or 'secondary'."""
    return _call(REPLICAS[replica] + "/stock")


def write(stock):
    """Writes always go to the Primary."""
    return _call(REPLICAS["primary"] + "/stock", "POST", {"stock": stock})


def pause_replication():
    return _call(REPLICAS["primary"] + "/admin/pause", "POST", {})


def resume_replication():
    return _call(REPLICAS["primary"] + "/admin/resume", "POST", {})


def replication_status():
    return _call(REPLICAS["primary"] + "/admin/status")


def main(argv):
    if len(argv) >= 2 and argv[0] == "read":
        print(read(argv[1]))
    elif len(argv) == 2 and argv[0] == "write":
        print(write(int(argv[1])))
    elif argv == ["pause"]:
        print(pause_replication())
    elif argv == ["resume"]:
        print(resume_replication())
    elif argv == ["status"]:
        print(replication_status())
    else:
        print(__doc__)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
