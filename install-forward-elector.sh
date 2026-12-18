#!/bin/bash
# Install or update the forwarder elector on a GATEWAY (wd-gw1, wd-gw2).
#
# ⛔ It copies its two files out of the checkout it is run from, to
# /usr/local/lib/wsprdaemon/, instead of running from a checkout.  The
# gateways' own checkouts must not be pulled for this: gw1's live reflector
# runs FROM its checkout (so a pull silently changes the reflector at its
# next restart), and gw2's carries local edits.  Copy this script with
# forward_election.py, forward_elector.py and forward-elector.service, then:
#     sudo bash install-forward-elector.sh
set -euo pipefail
SRC=$(cd "$(dirname "$0")" && pwd)
DST=/usr/local/lib/wsprdaemon
install -d -m 755 "$DST"
install -m 644 "$SRC/forward_election.py" "$DST/forward_election.py"
install -m 755 "$SRC/forward_elector.py" "$DST/forward_elector.py"
install -d -o wsprdaemon -g wsprdaemon -m 755 /var/lib/wsprdaemon/forward_elector
install -m 644 "$SRC/forward-elector.service" /etc/systemd/system/forward-elector.service
python3 -c "import sys; sys.path.insert(0, '$DST'); import forward_elector" 
systemctl daemon-reload
systemctl enable -q forward-elector
systemctl restart forward-elector
sleep 5
systemctl is-active forward-elector
