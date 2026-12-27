"""`pg2lake s3`: sign in to S3, and see whether that works.

  s3 login               ask which login to use; --profile, --browser and --access-key answer that beforehand
  s3 status [s3://...]   which login is used and, for a folder, whether pg2lake can write there

The login is shared with the interface (see storage/s3_login.py).
"""

import getpass
import subprocess
import sys

BROWSER, KEY = "Sign in with AWS in the browser", "Enter an access key"


def _ask(question: str, secret: bool = False) -> str:
    """One answer from the terminal. A secret isn't shown while typing."""
    try:
        return (getpass.getpass(question) if secret else input(question)).strip()
    except EOFError:
        raise ValueError("Nothing was entered") from None


def _choose(options: list[str]) -> str:
    """Let the user pick one by number; Enter takes the first."""
    print("How should pg2lake sign in to S3?")
    for i, option in enumerate(options, 1):
        print(f"  {i}. {option}")
    answer = _ask("Number [1]: ") or "1"
    if not (answer.isdecimal() and 1 <= int(answer) <= len(options)):
        raise ValueError(f"Enter a number from 1 to {len(options)}")
    return options[int(answer) - 1]


def _browser(name: str) -> None:
    """Sign in to this AWS login in the browser, making it if it is new."""
    from ..storage import aws_logins

    if not aws_logins.has_tool():
        raise ValueError("Signing in with the browser needs AWS's command line tool: https://aws.amazon.com/cli/. "
                         "Or use an access key: pg2lake s3 login --access-key")
    login = next((x for x in aws_logins.found() if x.name == name), aws_logins.AwsLogin(name))
    if subprocess.run(aws_logins.command(login)).returncode:            # it talks to the user itself
        raise ValueError("AWS didn't sign in")


def _use_aws(name: str, browser: bool) -> None:
    """Use an AWS login. One that has ended is renewed in the browser first."""
    from ..storage import aws_logins, s3, s3_login

    login = next((x for x in aws_logins.found() if x.name == name), None)
    if not login and not browser:
        names = ", ".join(x.name for x in aws_logins.found()) or "none"
        raise ValueError(f"There is no AWS login {name!r} on this computer (found: {names}). To make it: "
                         f"pg2lake s3 login --browser --profile {name}")
    if not browser and login.browser and not s3.works(name):
        if not sys.stdin.isatty():
            raise ValueError(f"The AWS login {name!r} has ended. Sign in again: pg2lake s3 login --browser --profile {name}")
        print(f"The AWS login {name!r} has ended: sign in again in the browser")
        browser = True
    if browser:
        _browser(name)
    s3_login.use_aws(name)


def _use_key(endpoint: str) -> None:
    """Ask for an access key. It isn't an option, because those end up in the shell's history."""
    from ..storage import s3_login

    s3_login.use_key(_ask("Access key ID: "), _ask("Secret access key (not shown): ", secret=True), endpoint)


def login(args) -> None:
    """`pg2lake s3 login`."""
    from ..storage import aws_logins, s3_login

    if args.access_key and (args.profile or args.browser):
        raise ValueError("Use either --access-key, or --profile and --browser")
    if args.endpoint and not args.access_key:
        raise ValueError("--endpoint goes with --access-key")
    if args.access_key:
        _use_key(args.endpoint)
    elif args.profile or args.browser:
        _use_aws(args.profile or aws_logins.NEW_LOGIN, args.browser)
    elif not sys.stdin.isatty():
        raise ValueError("Say which login to use: --profile NAME, --browser or --access-key. Without a terminal you can also "
                         "set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
    else:
        known = {f"AWS login {x.name!r}": x.name for x in aws_logins.found()}
        choice = _choose([*known, BROWSER, KEY])
        if choice == KEY:
            _use_key("")
        else:
            _use_aws(known.get(choice, aws_logins.NEW_LOGIN), choice == BROWSER)
    print(f"✓ Saved in {s3_login.saved_in()}")
    if s3_login.from_environment():
        print("  But AWS_ACCESS_KEY_ID is set, and wins over it. To use the saved login: unset AWS_ACCESS_KEY_ID")
    status(args)


def status(args) -> None:
    """`pg2lake s3 status`: also proves that a folder can be written to, if one is given."""
    from ..storage import s3, s3_login

    name = s3_login.in_use()
    if not name and not args.folder:
        raise ValueError("No S3 login was found. Sign in with: pg2lake s3 login")
    print(f"S3 login: {name or 'none found; trying what AWS offers on this machine'}")
    if args.folder:
        folder = s3.clean(s3.typed(args.folder))
        s3.check_writable(folder)
        print(f"✓ pg2lake can read and write in {folder}")
    else:
        print("To test it with a bucket: pg2lake s3 status s3://bucket/folder")


def cmd_s3(args) -> None:
    """`pg2lake s3`."""
    {"login": login, "status": status}[args.action](args)


def add_commands(sub) -> None:
    """Add `s3` to the parser."""
    p = sub.add_parser("s3", help="sign in to S3, or check the login")
    p.add_argument("action", choices=["login", "status"],
                   help="login: choose how to sign in, for this and the interface; status: which login is used")
    p.add_argument("folder", nargs="?", default="", help="s3://bucket/folder: also check that pg2lake can write there")
    p.add_argument("--profile", default="", metavar="NAME", help="login: use this AWS login of your computer (from ~/.aws)")
    p.add_argument("--browser", action="store_true", help="login: sign in with AWS in the browser")
    p.add_argument("--access-key", action="store_true", help="login: ask for an access key")
    p.add_argument("--endpoint", default="", metavar="URL", help="login: with --access-key, for a service other than AWS")
    p.set_defaults(func=cmd_s3)
