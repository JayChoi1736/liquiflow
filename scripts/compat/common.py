"""What the Python clients of scripts/compat_check.sh have in common."""

import sys

LOCAL = {"127.0.0.1", "::1", "localhost"}


def stay_local():
    """Lets this process look up and reach nothing but this machine.

    An audit hook sees each call of the socket module and cannot be removed, so
    no library can reach a Binance host by mistake.
    """

    def hook(event, args):
        if event == "socket.getaddrinfo":
            host = args[0]
        elif event in ("socket.connect", "socket.sendto") and isinstance(args[1], tuple):
            host = args[1][0]
        else:
            return
        if host not in LOCAL:
            raise PermissionError(f"the check must not contact {host}")

    sys.addaudithook(hook)


def report(client, kind, name, problems=(), limit=""):
    """Prints one result for scripts/compat/report.py.

    limit says why the connector cannot present a reply that it has received.
    """
    problems = [" ".join(str(p).split()) for p in problems]
    more = f"; and {len(problems) - 3} more" if len(problems) > 3 else ""
    result = "FAIL" if problems else "LIMIT" if limit else "PASS"
    print(result, client, kind, name, "; ".join(problems[:3]) + more or limit, sep="\t", flush=True)
