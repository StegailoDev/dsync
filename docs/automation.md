# Scripts and agents

Everything a program needs to run dsync and to understand what happened:
one JSON object per line, exit codes, and names for errors that do not change.

```sh
dsync --json ./data/ user@server:data/
```

dsync never asks questions, but `ssh` may. With `-e "ssh -o BatchMode=yes"` it fails
instead of waiting for a password.

## Exit status

| status | meaning |
|---|---|
| `0` | done |
| `1` | failed; `error.code` tells why |
| `2` | the command makes no sense, so trying it again is useless |
| `23` | done, but some files failed; there is a warning for each |
| `130` | interrupted |

The same command can always be run again: what has arrived is not sent twice.

## JSON

With `--json`, stdout has nothing but JSON, one object per line. Each has an
`event`. New fields and events may be added, so ignore what you do not know.

| `event` | when | fields |
|---|---|---|
| `file` | with `-v` or `-n`, for every file | `path` |
| `deleted` | with `-v` or `-n`, for every deleted entry | `path` |
| `warning` | a file failed, or something else needs attention | `message` |
| `info` | with `-v`: how it connected and the like | `message` |
| `progress` | with `-P`, once a second | `bytes_done`, `bytes_total`, `files_done`, `files_total`, `list_complete`, `elapsed_s` |
| `watching` | `dsync watch`: both sides are the same now | `files`, `bytes` |
| `synced` | `dsync watch`: changes were copied | `to_dst`, `to_src`, `moved`, `deleted`, `literal_bytes`, `elapsed_s` |
| `report` | the last line, if it worked | see below |
| `cleaned` | the last line of `dsync clean` | `removed` (`path`, `size` and `mtime` of each), `bytes`, `in_use`, `newer`, `failed` |
| `update` | the last line of `dsync update` | `installed` (the version before), `version` (the latest, or the one you asked for), `updated`, `path` |
| `probe` | the last line of `dsync probe` | `routes`, `fastest`, `compression` |
| `error` | the last line, if it failed | `error` |

```json
{"event":"file","path":"reports/2026.csv"}
{"event":"report","files":120,"dirs":8,"bytes":73400320,"files_transferred":1,"files_unchanged":119,"files_deleted":0,"files_ignored":14,"errors":0,"elapsed_s":0.412,"failed":[]}
```

This is a part of the report. `files_transferred`, `files_unchanged` and
`files_deleted` say what was done, or with `-n` what would be. `errors` are files
that failed, and `files_ignored` those left out by `--ignore`, `--since` and the like.
`literal_bytes` had to be sent, `matched_bytes` were there already.

`failed` tells which files failed and why, with the [codes](automation.md#errors) below. There are at
most 10,000 from each side, and none from the other side if its dsync is older than 0.6.

```json
"failed":[{"path":"reports/2025.csv","code":"permission_denied","message":"Permission denied (os error 13)"}]
```

## Errors

```json
{"event":"error","error":{"code":"not_found","message":"there is no file or directory data","hint":null}}
```

`message` is for people and may change. `hint` says what may help, or is `null`.

| `code` | meaning |
|---|---|
| `usage` | options or places that make no sense, or not together |
| `not_found` | a file, bucket or the like does not exist |
| `permission_denied` | not allowed to read or write there |
| `authentication` | a wrong token, key, password or certificate, or none |
| `connection` | the other side cannot be reached, or the connection broke for good |
| `not_installed` | dsync could not be started on the other computer |
| `incompatible` | the dsync on the other side is too old for this |
| `conflict` | something is in the way |
| `corrupt` | contents do not match their checksum |
| `disk_full` | no space left |
| `other` | everything else |

Only `connection` is worth another try after a while. dsync has then already tried
several times by itself, see `--retries`.

## See first, then do

```sh
dsync --json -n --delete ./site/ user@server:/var/www/   # lists it, changes nothing
dsync --json --delete ./site/ user@server:/var/www/
```

`-n` compares both sides as usual. Look at the `deleted` events before you run the
command without it. If nobody looks, let [two options](cli.md#not-losing-anything) do it:

```sh
dsync --json --delete --max-delete 50 --backup-dir ../www-old ./site/ user@server:/var/www/
```

If more than 50 files would be deleted, none are, and the exit status is `23`. What was
replaced or deleted is in `/var/www-old`.

## Recipes

```sh
# What has changed in the last 24 hours, without what can be built again
dsync --json --since 24h --ignore node_modules/ --ignore target/ ./work/ s3://bucket/work/

# An archive of what was not touched this year
dsync --json --before 2026-01-01 ./projects/ user@nas:archive/

# At most 5 MiB per second, so that others can work, too
dsync --json --bwlimit 5M ./videos/ s3://bucket/videos/

# A file that has to be the right one
dsync --json --digest sha256:9f86d0… https://example.com/image.iso ./image.iso
```

```sh
# Backups with a new name each time: leave nothing behind, and remove what
# is there after a crash
dsync --json --no-resume "db-$(date +%F).tar" s3://bucket/backups/
dsync --json clean s3://bucket/backups/

# Only what another program has chosen
find-new-reports | dsync --json --files-from - user@server:reports ./reports/
```

```python
import json, subprocess

run = subprocess.run(["dsync", "--json", "data/", "user@server:data/"],
                     capture_output=True, text=True)
last = json.loads(run.stdout.splitlines()[-1])
if last["event"] == "error":
    raise RuntimeError(f"{last['error']['code']}: {last['error']['message']}")
print(last["files_transferred"], "files updated,", last["errors"], "failed")
```

Rust and C programs need no second process: see the [crate](rust.md) and the
[C library](c.md). For language models, all of this is one text file:
[llms.txt](https://dsync.stegailo.com/llms.txt).
