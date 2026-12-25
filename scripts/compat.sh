# Sourced by the other scripts so they run the same on macOS (bash 3.2, BSD date, python3 only),
# Linux and Git Bash.

# macOS and most Linux distributions have python3 but no python.
command -v python >/dev/null 2>&1 || python() { python3 "$@"; }

# GNU date takes -d; BSD date takes -r (epoch) and -j -f (parsing).
if date -u -d @0 +%s >/dev/null 2>&1; then
  # epoch_fmt <epoch> <format>: format a Unix time in UTC.
  epoch_fmt() { date -u -d "@$1" "+$2"; }
  # iso_epoch <timestamp>: Unix time of a UTC timestamp such as Docker's 2026-12-02T04:03:57.123456789Z.
  iso_epoch() { date -u -d "$1" +%s; }
else
  epoch_fmt() { date -u -r "$1" "+$2"; }
  iso_epoch() { local t=${1%Z}; date -j -u -f %Y-%m-%dT%H:%M:%S "${t%%.*}" +%s; }
fi

# rel_path <path> <base>: realpath --relative-to, which macOS lacks.
rel_path() { python -c 'import os, sys; print(os.path.relpath(os.path.realpath(sys.argv[1]), os.path.realpath(sys.argv[2])).replace(os.sep, "/"))' "$1" "$2"; }
