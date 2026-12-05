"""Read-only Predict mainnet probe. Compare same-host first arrivals; never emit OMS events."""
import argparse
import asyncio
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import statistics
import time

import aiohttp
from eth_utils import event_abi_to_log_topic
from predict_sdk import ChainId
from predict_sdk.abis import CTF_EXCHANGE_ABI
from predict_sdk.constants import ADDRESSES_BY_CHAIN_ID
from websockets.asyncio.client import connect

from probe_predict_order_capabilities import authenticated_context


def distribution(values):
    if not values:
        return {"n": 0}
    values = sorted(v / 1e6 for v in values)
    return {"n": len(values), "p50_ms": round(statistics.median(values), 1),
            "p95_ms": round(values[math.ceil(.95 * len(values)) - 1], 1),
            "min_ms": round(values[0], 1), "max_ms": round(values[-1], 1),
            "positive": sum(v > 0 for v in values)}


def compare(rows, start, stop, pairs=None):
    chain, rest = defaultdict(dict), defaultdict(dict)
    wallet = defaultdict(dict)
    removed = set()
    counts = Counter()
    for row in rows:
        source, t = row["source"], row["mono_ns"]
        counts[source] += 1
        if source == "wallet":
            wallet[row["kind"]].setdefault((row["settlement"], row["order"]), t)
        elif source == "chain":
            identity = (row["block_hash"], row["log_index"])
            if row["removed"]:
                removed.add(identity)
            else:
                chain[row["tx"], row["order"]].setdefault(identity, row)
        elif source == "rest":
            leg = row["settlement"], row["asset"], row["amount"]
            rest[row["tx"], row["order"]].setdefault(leg, row)

    deltas, success_deltas, submitted_deltas = [], [], []
    unmatched = Counter()
    paired_transactions = set()
    for key in chain.keys() | rest.keys():
        logs = [r for event, r in chain.get(key, {}).items() if event not in removed]
        legs = list(rest.get(key, {}).values())
        times = [r["mono_ns"] for r in logs + legs]
        if not times or not start <= min(times) < stop:
            continue
        if not logs or not legs:
            unmatched["rest_only" if legs else "chain_only"] += 1
            continue
        if len(logs) != 1 or len(legs) != 1:
            unmatched["ambiguous"] += 1
            continue
        log, leg = logs[0], legs[0]
        if (log["asset"], log["amount"]) != (leg["asset"], leg["amount"]):
            unmatched["different_terms"] += 1
            continue
        deltas.append(leg["mono_ns"] - log["mono_ns"])
        paired_transactions.add(leg["tx"])
        wallet_key = (leg["settlement"], leg["order"])
        if pairs is not None:
            pairs.writerow([leg["tx"], leg["order"], leg["settlement"], log["block_hash"],
                            log["log_index"], leg["asset"], leg["amount"], log["mono_ns"],
                            leg["mono_ns"], wallet["orderTransactionSuccess"].get(wallet_key),
                            wallet["orderTransactionSubmitted"].get(wallet_key)])
        for kind, result in [("orderTransactionSuccess", success_deltas),
                             ("orderTransactionSubmitted", submitted_deltas)]:
            if wallet_key in wallet[kind]:
                result.append(wallet[kind][wallet_key] - log["mono_ns"])
    return {"observations": dict(counts), "unmatched_keys": dict(unmatched),
            "paired_transactions": len(paired_transactions), "rest_minus_chain": distribution(deltas),
            "wallet_success_minus_chain": distribution(success_deltas),
            "wallet_submitted_minus_chain": distribution(submitted_deltas),
            "removed_logs": len(removed)}


async def observe(seconds, poll, output):
    _, _, owner, _, _, session, _ = authenticated_context()
    token = session.headers["Authorization"].removeprefix("Bearer ")
    api_key = session.headers["x-api-key"]
    session.close()
    topic = "predictWalletEvents/" + token
    addresses = ADDRESSES_BY_CHAIN_ID[ChainId.BNB_MAINNET]
    exchanges = [addresses.CTF_EXCHANGE, addresses.NEG_RISK_CTF_EXCHANGE,
                 addresses.YIELD_BEARING_CTF_EXCHANGE, addresses.YIELD_BEARING_NEG_RISK_CTF_EXCHANGE]
    abi = next(e for e in CTF_EXCHANGE_ABI if e.get("name") == "OrderFilled")
    event_topic = "0x" + event_abi_to_log_topic(abi).hex()
    rows = []
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    with (output / "arrivals.jsonl").open("x") as file:
        def record(source, received, **fields):
            row = {"source": source, "mono_ns": received[0], "utc_ns": received[1], **fields}
            rows.append(row)
            file.write(json.dumps(row, separators=(",", ":")) + "\n")

        def stamp():
            return time.monotonic_ns(), time.time_ns()

        async with (connect("wss://bsc-rpc.publicnode.com", open_timeout=8) as chain,
                    connect("wss://ws.predict.fun/ws", additional_headers={"x-api-key": api_key},
                            open_timeout=8) as venue,
                    aiohttp.ClientSession(headers={"x-api-key": api_key, "Accept-Encoding": "gzip"},
                                          timeout=aiohttp.ClientTimeout(total=8)) as http):
            await chain.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
                                         "params": ["logs", {"address": exchanges, "topics": [event_topic]}]}))
            ack = json.loads(await asyncio.wait_for(chain.recv(), 8))
            if ack.get("id") != 1 or not ack.get("result"):
                raise RuntimeError("chain subscription rejected")
            await venue.send(json.dumps({"method": "subscribe", "requestId": 1, "params": [topic]}))
            async with asyncio.timeout(10):
                while True:
                    msg = json.loads(await venue.recv())
                    if msg.get("type") == "R" and msg.get("requestId") == 1:
                        if msg.get("success") is not True:
                            raise RuntimeError("wallet subscription rejected")
                        break
                    if msg.get("topic") == "heartbeat":
                        await venue.send(json.dumps({"method": "heartbeat", "data": msg["data"]}))

            async def chain_feed():
                async for wire in chain:
                    t = stamp()
                    log = json.loads(wire)["params"]["result"]
                    data = bytes.fromhex(log["data"][2:])
                    if len(data) != 160 or len(log["topics"]) != 4:
                        raise ValueError("unexpected OrderFilled ABI")
                    maker, taker, maker_amt, taker_amt, _ = [
                        int.from_bytes(data[i:i+32], "big") for i in range(0, 160, 32)]
                    if bool(maker) == bool(taker):
                        continue
                    record("chain", t, tx=log["transactionHash"].lower(), order=log["topics"][1].lower(),
                           asset=str(maker or taker), amount=str(maker_amt if maker else taker_amt),
                           block_hash=log["blockHash"], log_index=int(log["logIndex"], 16),
                           removed=log["removed"])

            async def wallet_feed():
                async for wire in venue:
                    t = stamp()
                    msg = json.loads(wire)
                    if msg.get("topic") == "heartbeat":
                        await venue.send(json.dumps({"method": "heartbeat", "data": msg["data"]}))
                    elif msg.get("topic") == topic:
                        event = msg["data"]
                        if event["walletAddress"].lower() != owner.lower():
                            raise ValueError("wallet identity mismatch")
                        record("wallet", t, kind=event["type"], order=event["orderHash"].lower(),
                               settlement=event.get("settlementId"), venue_ms=event["timestamp"])

            async def polling():
                previous = set()
                while True:
                    begin = time.monotonic()
                    async with http.get("https://api.predict.fun/v1/orders/matches",
                                        params={"first": 100}, allow_redirects=False) as response:
                        response.raise_for_status()
                        wire = await response.read()
                        t = stamp()
                    page = json.loads(wire)
                    if page.get("success") is not True:
                        raise ValueError("match history unavailable")
                    current = set()
                    for r in page["data"]:
                        tid = r["transactionHash"].lower()
                        for leg in [r["taker"], *r["makers"]]:
                            h = leg["hash"].lower()
                            uid = tid, h, r["settlementId"], leg["outcome"]["onChainId"], leg["amount"]
                            current.add(uid)
                            if uid not in previous:
                                record("rest", t, tx=tid, order=h, settlement=r["settlementId"],
                                       asset=str(leg["outcome"]["onChainId"]), amount=str(leg["amount"]))
                    record("rest_poll", t, overlap=len(previous & current), rows=len(page["data"]))
                    previous = current
                    await asyncio.sleep(max(0, poll - (time.monotonic() - begin)))

            start = time.monotonic_ns()
            tasks = [asyncio.create_task(f()) for f in (chain_feed, wallet_feed, polling)]
            try:
                done, _ = await asyncio.wait(tasks, timeout=seconds, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
                    raise RuntimeError("feed closed before end of observation")
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            end = time.monotonic_ns()
    # Exclude the initial history page and allow trailing arrivals to match.
    window = (start + 5_000_000_000, end - 5_000_000_000)
    summarize(output, rows, window, seconds, poll)


def summarize(output, rows, window, seconds, poll):
    with (output / "pairs.csv").open("x", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(("transaction_hash", "order_hash", "settlement_id", "block_hash", "log_index",
                         "asset", "shares_wei", "chain_mono_ns", "rest_mono_ns",
                         "wallet_success_mono_ns", "wallet_submitted_mono_ns"))
        result = compare(rows, *window, pairs=writer)
    summary = {"seconds": seconds, "poll_seconds": poll, "comparison_window_ns": window,
               **result}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for arrival timestamps and summary")
    parser.add_argument("--seconds", default=90, type=int)
    parser.add_argument("--poll-seconds", default=1., type=float)
    args = parser.parse_args()
    if not 20 <= args.seconds <= 300 or not .5 <= args.poll_seconds <= 3:
        parser.error("use 20–300 seconds and a 0.5–3 second polling interval")
    asyncio.run(observe(args.seconds, args.poll_seconds, args.output))
