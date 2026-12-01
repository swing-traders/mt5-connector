#!/bin/sh
# Turns the EA's order timing on in every chart template of the terminal's baked state, which each
# start restores. Only the burst test's image, built over the connector's, runs it, as root.
set -eu

for directory in /opt/mt5-baked/terminal/Profiles/Templates \
    /opt/mt5-baked/terminal/MQL5/Profiles/Templates; do
    for template in "$directory"/ticks*.tpl; do
        # The terminal reads a template only as it saves one: UTF-16LE behind a byte-order mark, CRLF.
        iconv -f UTF-16LE -t UTF-8 "$template" \
            | sed 's/^TimeOrders=false\r$/TimeOrders=true\r/' \
            | iconv -f UTF-8 -t UTF-16LE >"$template.timed"
        if ! iconv -f UTF-16LE -t UTF-8 "$template.timed" | grep -q '^TimeOrders=true'; then
            echo "$template sets no TimeOrders=false to turn on" >&2
            exit 1
        fi
        mv "$template.timed" "$template"
        echo "order timing on in $template"
    done
done
