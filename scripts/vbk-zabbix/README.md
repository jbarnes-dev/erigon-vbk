# Zabbix 5 monitoring for the private VBK archive

Install this optional check on the host running the **private VBK archive RPC**. Enable it when that listener is available. The check uses Python 3 and makes one read-only `vbk_status` POST to literal IPv4 loopback every minute. It uses a two-second socket timeout and requires no credentials.

## Install on the Erigon host

These commands use the Arch classic agent paths on etherone. Check that the running agent includes `/etc/zabbix/zabbix_agentd.conf.d/*.conf`. Review any existing files at the destination paths. In `vbk_status.conf`, set `--port` to match the isolated node's `--vbk.proof.port`. Keep the listener on loopback.

From this directory, as root:

```sh
install -D -o root -g root -m 0755 vbk_status.py /usr/local/lib/zabbix/vbk_status.py
runuser -u zabbix -- /usr/bin/python3 /usr/local/lib/zabbix/vbk_status.py --port 9545
```

Use the configured port in the direct check. Expect `"rpcFailed":0` and an archive report. Check `detail` if the response says `"rpcFailed":1`.

```sh
conf=/etc/zabbix/zabbix_agentd.conf
install -o root -g root -m 0644 vbk_status.conf /etc/zabbix/zabbix_agentd.conf.d/vbk_status.conf &&
    zabbix_agentd -c "$conf" -T &&
    runuser -u zabbix -- zabbix_agentd -c "$conf" -t erigon.vbk.report
```

After the agent test returns the expected JSON, reload the UserParameters.

```sh
zabbix_agentd -c /etc/zabbix/zabbix_agentd.conf -R userparameter_reload
```

The commands above use the classic 8.0 agent already deployed on etherone. Check collection in Latest data after import and after agent or server upgrades. Zabbix 5.0's compatibility table specifies agents through 5.0.x. [Zabbix 5.0 compatibility](https://www.zabbix.com/documentation/5.0/en/manual/appendix/compatibility) · [Classic agent command reference](https://www.zabbix.com/documentation/8.0/en/manpages/zabbix_agentd)

## Configure Zabbix

1. In **Configuration → Templates → Import**, import [template.xml](template.xml), enable creation of groups, templates, items and triggers, and leave deletion of missing objects off.
2. In **Configuration → Hosts → Items**, find the item type of an existing agent check. If the host uses active checks, change the **Erigon VBK archive report** master item to **Zabbix agent (active)**. Link **Template Erigon VBK Archive** to the host running the private listener.
3. In **Monitoring → Latest data**, confirm that the master JSON and dependent values arrive each minute. Confirm publication progress against the checkpoint and last successful finalized height. A lag of `-1` means unavailable. A poll age of `-1` means the poll has yet to report a usable timestamp. If `rpcFailed` is 1, the report includes a failure cause. The dependent archive items keep their last received values and timestamps until a successful RPC sample arrives.
4. Configure or verify the trigger action and recipient media for this host. Check collection and notification delivery during your change window.

| Problem | Default condition | Severity |
| --- | --- | --- |
| RPC check failing | Three consecutive failed samples in five minutes, including HTTP errors, RPC errors and invalid responses | Average |
| Report missing | Five minutes without a master report | High |
| Capture writer failed | `writerFailed` is true | High |
| Archive poll failed | Latest poll state is `error` | Average |
| Poll stale | Last completed poll older than 90 seconds, or three consecutive successful RPC samples with a missing or invalid poll timestamp | High |
| Lag | Finalized height exceeds the checkpoint by more than 64 blocks for three consecutive samples in five minutes | Warning |
| Capture gap | Three consecutive samples with state `gap` | Warning |
| Pending queue near capacity | At least 768 entries for three consecutive samples in five minutes, while the queue has room | Warning |
| Pending queue full | `pendingFull` is true | High |

The lag, poll age and pending warning thresholds can be set with host macros `{$VBK.LAG.WARN}`, `{$VBK.POLL.MAXAGE}` and `{$VBK.PENDING.WARN}`, respectively. The full queue holds 1,024 entries. For capture and poll errors, check Erigon logs. An occasional HTTP 503 can occur when a proof request is using the private listener. [Zabbix 5.0 template format](https://www.zabbix.com/documentation/5.0/en/manual/xml_export_import/templates) · [Zabbix 5.0 trigger functions](https://www.zabbix.com/documentation/5.0/en/manual/appendix/triggers/functions)

Archive problems stay open until the latest RPC sample succeeds and the affected metric shows recovery. Unknown lag and poll age cannot clear their respective problems. To check this behavior before relying on notifications, use an isolated test host and a fake `vbk_status` listener. Send a writer failure, then HTTP 503, then a healthy writer sample. In **Monitoring → Problems**, the writer problem should stay open through the 503 and close after the healthy sample.

Use the execution or consensus client's own finalized-height monitor to catch stalled chain finality. The archive poll can stay fresh with zero lag while the finalized height stops advancing. The **Erigon VBK observed finalized height** item can also help investigate, but zero in that item means the last poll did not obtain a finalized tip.

If taking the private listener out of service, unlink the template from that host and remove the separate `vbk_status.conf` include before reloading UserParameters.

## Verify offline

```sh
docker build -t erigon-vbk-zabbix .
docker run --rm --network none erigon-vbk-zabbix
```

The tests also run with `python3 -B -m unittest -v` from this directory.

## Offline backfill alerts

Use `backfill.xml` independently of the private RPC template. It works during historical sync before the live listener exists. The watchdog needs Python 3.9+ on Linux and the existing runner's combined run.log, progress.jsonl and backfill.lock. Run it in the host PID namespace with access to the runner's file descriptors. It checks the exact lock device and inode, including inherited Bash descriptor 9. No archive directory permissions need changing.

A missing runner lock before the last completion marker fails the check immediately. A held lock with no completed batch for 600 seconds also fails. Each pass starts a fresh grace period. After pass three finishes, allow 49 minutes for recovery status and seven sample commands with six-minute deadlines. The final marker keeps the check healthy until another run starts. Always run the separate offline verification after exit.

From the fork root on pleione2, copy the small files into the operator's home on etherone.

```sh
scp scripts/vbk-watch.py scripts/vbk-check.py scripts/vbk-zabbix/vbk-backfill-watch.service scripts/vbk-zabbix/vbk-backfill-watch.timer etherone:
```

On etherone as root, check the report first. The defaults assume /mnt/ethdata/vbk-shadow. For a different VBK_ROOT, set it for the direct check and adjust the service Environment line before installing. Keep the monitor independent of the backfill process.

```sh
cd "$HOME"
python3 vbk-check.py progress
python3 vbk-watch.py
```

Expect running, checking or completed. Investigate stopped, stalled or error before proceeding. If Bash holds the lock but the report disagrees, check host /proc visibility and the runner's descriptor 9. Do not launch a second runner based on a watchdog alert.

```sh
install -D -m 0755 vbk-watch.py /usr/local/lib/zabbix/vbk-watch.py
install -m 0644 vbk-backfill-watch.service vbk-backfill-watch.timer /etc/systemd/system/
systemctl daemon-reload
systemctl start vbk-backfill-watch.service &&
    systemctl enable --now vbk-backfill-watch.timer
journalctl -u vbk-backfill-watch.service -n 8 --no-pager
runuser -u zabbix -- stat -c %Y /run/vbk-backfill/healthy
```

Only a successful check touches the empty heartbeat file. The timer repeats every minute. The service records the JSON report in the journal. A failed check leaves the last success timestamp intact. The monitor writes nothing to the archive.

Import backfill.xml into Zabbix 5 and link **Template Erigon VBK Backfill** to this host. Confirm the agent reports the heartbeat modification time every minute. The High trigger checks for clock difference over 240 seconds or missing data for five minutes. Keep the agent and server clocks synchronized. Check notification action filters and test delivery on an isolated monitored host by stopping only the timer, then restarting it and verifying recovery. No agent UserParameter or access to the private archive is required.

After the final verification, unlink and clear this separate template before disabling the timer with `systemctl disable --now vbk-backfill-watch.timer`. The private live monitor has its own configuration.
