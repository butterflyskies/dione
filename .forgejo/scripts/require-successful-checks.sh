#!/bin/sh
set -eu

if [ "$#" -ne 9 ]; then
    echo "expected all nine required check results, got $#" >&2
    exit 1
fi

for name in hygiene format lint test package msrv build audit extension; do
    check=$1
    shift
    case "$check" in
        "$name=success") ;;
        *)
            echo "required check did not succeed: $check" >&2
            exit 1
            ;;
    esac
done
