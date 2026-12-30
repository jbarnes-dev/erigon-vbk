#!/usr/bin/env python3
import argparse
import http.client
import json
import time


STATES = ("starting", "ok", "catching_up", "gap", "error")
UINT_FIELDS = ("checkpoint", "finalized", "lastPollUnix", "pending")
FLAG_FIELDS = ("pendingFull", "writerFailed")
MAX_BODY = 16 * 1024


def read_rpc(port):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        call = {"jsonrpc": "2.0", "id": 1, "method": "vbk_status", "params": []}
        conn.request("POST", "/", json.dumps(call), {"Content-Type": "application/json"})
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        body = response.read(MAX_BODY + 1)
    finally:
        conn.close()
    if len(body) > MAX_BODY:
        raise ValueError("RPC response too large")
    reply = json.loads(body)
    if (not isinstance(reply, dict) or reply.get("jsonrpc") != "2.0"
            or type(reply.get("id")) is not int or reply["id"] != 1):
        raise ValueError("invalid RPC response")
    if "error" in reply:
        error = reply["error"]
        code = error.get("code") if isinstance(error, dict) else None
        raise ValueError(f"RPC error {code}" if type(code) is int else "RPC error")
    return reply.get("result")


def check(port):
    try:
        status = read_rpc(port)
        if not isinstance(status, dict) or status.get("state") not in STATES:
            raise ValueError("invalid archive state")
        for key in UINT_FIELDS:
            value = status.get(key)
            if type(value) is not int or not 0 <= value < 2**64:
                raise ValueError(f"invalid archive {key}")
        for key in FLAG_FIELDS:
            if type(status.get(key)) is not bool:
                raise ValueError(f"invalid archive {key}")
    except (OSError, http.client.HTTPException, ValueError, RecursionError) as exc:
        detail = str(exc) if type(exc) is ValueError else type(exc).__name__
        return dict(rpcFailed=1, detail=detail, state="unavailable")

    now = int(time.time())
    stamp = status["lastPollUnix"]
    tip = status["finalized"]
    checkpoint = status["checkpoint"]
    state = status["state"]
    return dict(rpcFailed=0, state=state, checkpoint=checkpoint, finalized=tip,
                lastPollUnix=stamp, pending=status["pending"],
                pendingFull=int(status["pendingFull"]), writerFailed=int(status["writerFailed"]),
                lag=tip - checkpoint if tip and tip >= checkpoint else -1,
                pollAge=now - stamp if 0 < stamp <= now else -1,
                pollError=int(state == "error"), gap=int(state == "gap"))


def main():
    parser = argparse.ArgumentParser(description="Report health of the local VBK archive for Zabbix")
    parser.add_argument("--port", type=int, default=9545, help="VBK private RPC port (default 9545)")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    print(json.dumps(check(args.port), separators=(",", ":")))


if __name__ == "__main__":
    main()
