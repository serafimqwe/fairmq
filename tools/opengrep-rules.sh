#!/bin/sh
# Fetches Opengrep's community rules into .opengrep-rules/ at a pinned commit;
# git checks the content against the commit hash. The project's own rules
# live in .opengrep/.
set -eu
REV=f1d2b562b414783763fd02a6ed2736eaed622efa
DIR=.opengrep-rules
if [ "$(git -C "$DIR" rev-parse HEAD 2>/dev/null || true)" = "$REV" ]; then exit 0; fi
rm -rf "$DIR"
git init -q "$DIR"
git -C "$DIR" fetch -q --depth 1 https://github.com/opengrep/opengrep-rules.git "$REV"
git -C "$DIR" checkout -q FETCH_HEAD
