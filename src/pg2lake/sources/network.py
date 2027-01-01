"""Can a database server be reached at all? For telling a network problem from a wrong login after connecting failed."""

import socket

TRY_S = 5


def shown(host: str, port) -> str:
    """host:port, with the brackets that an IPv6 address needs."""
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def why_unreachable(host: str, port, server: str) -> str:
    """Why nothing answers at this address, or "" if something does. `server`: what should, such as Postgres."""
    try:
        with socket.create_connection((host, int(port)), timeout=TRY_S):
            return ""
    except socket.gaierror:
        return "there is no computer with this name"
    except TimeoutError:
        return f"no answer within {TRY_S} s. A firewall may be in the way"
    except ConnectionRefusedError:
        return f"nothing listens there. Is {server} running, and is the port right?"
    except (OSError, ValueError, OverflowError) as error:
        return str(error)
