# Which account uploaded a spot

`wsprdaemon.spots`, `wsprdaemon.noise` and `psk.spots` have a column `upload_account`: the gateway login that the upload arrived under. The sender cannot choose it. Everything else that names a station (`rx_sign`, `rx_site`, `rx_id`, `host_id`) comes from inside the upload.

| `upload_account` | Meaning |
|---|---|
| empty | Unknown: the row is older than this column, or came through a gateway running reflector 2.7 or earlier |
| `noisegraphs` | The FTP login that older stations share. It does not say which station |
| anything else | The station's own account |

The account says who sent a spot. It does not say that the spot is right.

## Finding spots sent under another station's callsign

```sql
SELECT upload_account, rx_sign, count() AS spots, min(time), max(time)
FROM wsprdaemon.spots
WHERE time > now() - INTERVAL 7 DAY
  AND upload_account NOT IN ('', 'noisegraphs')
  AND upper(extract(upload_account, '[A-Za-z0-9]+')) != upper(extract(rx_sign, '[A-Za-z0-9]+'))
GROUP BY upload_account, rx_sign
ORDER BY spots DESC
```

To see who sent one station's spots, use `WHERE rx_sign = '...' GROUP BY upload_account`. The same queries work on `psk.spots`.

The server also logs `UPLOAD ACCOUNT MISMATCH`, once a day for each pair. Nothing is rejected, because one account may upload for several reporters.

These tables keep one row per key. If two accounts send the same spot, the row that arrived last is the one that stays.

## How it gets there

The reflector queues each file as `@<login>@<name as uploaded>`. The login is the folder the file was uploaded to. It is added even when the name already starts with `@`, and the server reads only the first login, so a station cannot name another account. Receipts on the gateway still show the name as uploaded.

If a gateway forwards to another gateway, the second one sees the relay's login. To keep the station's login, list the relay's account on the second gateway, in `reflector_destinations.json`:

```json
"relay_logins": ["the-relay-account"]
```

Do this only after the relay itself runs reflector 2.8.0, and only for a gateway you trust to name stations.

## Upgrade order

Use this order. The gateways go first, so that the servers only ever read a login that a gateway wrote:

1. All gateways, including any relay: reflector 2.8.0. Older servers treat the new names as ordinary files.
2. `relay_logins` on the gateways that receive from a relay.
3. `ch-sync-peers.sh` 1.0.8 on **every** server. Version 1.0.7 stops copying a table between servers when only one of them has the new column.
4. The servers: `wsprdaemon_server.py` 2.32.0. It adds the column when it starts. Existing rows are not rewritten.

To undo it, go back to the older programs. The extra column does no harm, except that step 3 still applies while the servers differ.
