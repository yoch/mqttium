#!/bin/sh
# Linker wrapper for `layout_ab.py layouts`: runs the usual link through `cc`, and keeps beside it
# everything needed to run that final link again (the arguments, one per line, and a copy of every
# object or archive the link reads, named relative to the directory, since rustc deletes its temporary
# objects after linking).
# The directory is named by LAYOUT_CAPTURE_DIR.
set -eu
dir=${LAYOUT_CAPTURE_DIR:?LAYOUT_CAPTURE_DIR names the capture directory}
rm -rf "$dir/inputs"
mkdir -p "$dir/inputs"
args="$dir/link.args"
: > "$args"
n=0
keep() {
    case $1 in
        *.o | *.rlib | *.a)
            if [ -f "$1" ]; then
                n=$((n + 1))
                copy="$dir/inputs/$n-$(basename "$1")"
                cp "$1" "$copy"
                printf '%s\n' "inputs/$n-$(basename "$1")" >> "$args"
                return
            fi
            ;;
    esac
    printf '%s\n' "$1" >> "$args"
}
for a in "$@"; do
    case $a in
        @*)
            # A response file: its arguments, one per line, are kept inline.
            while IFS= read -r line || [ -n "$line" ]; do keep "$line"; done < "${a#@}"
            ;;
        *) keep "$a" ;;
    esac
done
exec cc "$@"
