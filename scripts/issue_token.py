"""Generate a short-lived signed identity for the local demo."""

import os
import sys

from rental.auth import issue

if __name__ == "__main__":
    print(
        issue(
            sys.argv[1] if len(sys.argv) > 1 else "alice",
            os.getenv("AUTH_SECRET", "local-demo-auth-secret"),
        )
    )
