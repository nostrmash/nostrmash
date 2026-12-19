#!/usr/bin/env python3
"""Accept a replacement token directly from the operator's private terminal."""

import getpass
import os
from pathlib import Path
import re
import stat
import sys
import warnings


DIRECTORY = Path("/run/nostrmash-alert-rotation")
TOKEN = re.compile(r"[0-9]{5,20}:[A-Za-z0-9_-]{20,128}")


def stage_token(directory, token):
    if not TOKEN.fullmatch(token):
        raise ValueError("unexpected token format")
    directory.mkdir(mode=0o700, exist_ok=True)
    owner = directory.lstat()
    if not stat.S_ISDIR(owner.st_mode) or owner.st_uid != os.geteuid() or stat.S_IMODE(owner.st_mode) != 0o700:
        raise ValueError("staging directory is not private")
    with os.fdopen(os.open(directory / "replacement", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "w") as out:
        out.write(token + "\n")
        out.flush()
        os.fsync(out.fileno())


def main():
    if os.geteuid() != 0 or not sys.stdin.isatty():
        sys.exit("Use a private root terminal with input echo disabled.")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            token = getpass.getpass("Replacement Telegram bot token: ")
        stage_token(DIRECTORY, token)
    except (OSError, EOFError, ValueError, getpass.GetPassWarning):
        sys.exit("Token was not staged. Check the private terminal and whether a rotation is already staged.")
    print("Replacement staged privately.")


if __name__ == "__main__":
    main()
