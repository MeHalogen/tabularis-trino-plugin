"""Send one JSON-RPC line, keeping plugin stdin open until the response."""

import subprocess
import sys


def main():
    request = sys.stdin.readline()
    if not request.strip() or len(sys.argv) < 2:
        sys.exit("usage: printf '%s\\n' REQUEST | python3 scripts/rpc-once.py PLUGIN [ARGS...]")

    with subprocess.Popen(
        sys.argv[1:], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as plugin:
        try:
            plugin.stdin.write(request.rstrip("\r\n") + "\n")
            plugin.stdin.flush()
            response = plugin.stdout.readline()
            if not response:
                sys.exit("plugin exited without a JSON-RPC response")
            sys.stdout.write(response)
            plugin.stdin.close()
            if plugin.wait(timeout=5) != 0:
                sys.exit("plugin exited unsuccessfully after its response")
        finally:
            if plugin.poll() is None:
                plugin.kill()
                plugin.wait()


if __name__ == "__main__":
    main()
