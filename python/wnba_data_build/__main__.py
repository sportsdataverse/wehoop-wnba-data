import sys

from wnba_data_build.cli import main

if __name__ == "__main__":
    if sys.argv[1:2] == ["crosswalks"]:
        from wnba_data_build.crosswalks import main as reconcile

        sys.exit(reconcile(sys.argv[2:]))
    sys.exit(main())
