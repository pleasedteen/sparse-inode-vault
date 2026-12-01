"""Allow ``python -m snaplib`` as an alias for ``python -m snaplib.cli``."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
