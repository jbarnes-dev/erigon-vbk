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
