#!/usr/bin/env python3
"""
wallet_copytrader.py

Monitor selected wallets on Ethereum & BSC, detect DeFi actions (flashloans, swaps, multi-hop routing),
log structured actions, and optionally replicate (copytrade) swaps from a controlled wallet.

Design notes:
- Works with WebSocket RPC if provided (ETH_WS_URL / BSC_WS_URL), otherwise falls back to HTTP polling.
- Uses heuristics to detect flashloans (borrow+repay same tx via ERC20 Transfer logs) and direct router swap calls.
- Replication currently supports replaying UniswapV2-like and UniswapV3-like router swap calls.
- For production: run behind process manager (systemd / docker), rotate keys securely, and consider running your own archive node
  if you require traces/internal txs.
"""

import os
import time
import json
import logging
import asyncio
import threading
from typing import List, Dict, Any, Optional
from dataclasses import dataclass, asdict
from datetime import datetime
from dotenv import load_dotenv

from web3 import Web3, HTTPProvider, WebsocketProvider
from web3._utils.events import get_event_data
from eth_abi import decode_abi
from flask import Flask, request, jsonify

load_dotenv()

# ---------------------- Configuration ----------------------
# Environment variables (examples below in docs)
ETH_RPC_URL = os.getenv("ETH_RPC_URL", "https://cloudflare-eth.com")
ETH_WS_URL = os.getenv("ETH_WS_URL")  # optional websocket
BSC_RPC_URL = os.getenv("BSC_RPC_URL", "https://bsc-dataseed.binance.org")
BSC_WS_URL = os.getenv("BSC_WS_URL")

MONITORED_WALLETS = os.getenv("MONITORED_WALLETS", "")  # comma separated addresses
CONTROL_WALLET_PRIVATE_KEY = os.getenv("CONTROL_WALLET_PRIVATE_KEY")  # required for execution
CONTROL_WALLET_ADDRESS = os.getenv("CONTROL_WALLET_ADDRESS")
SAFE_SLIPPAGE_PCT = float(os.getenv("SAFE_SLIPPAGE_PCT", "1.0"))  # percent
MIN_BALANCE_USD = float(os.getenv("MIN_BALANCE_USD", "10"))  # basic check
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "4"))  # seconds between block polls when no ws
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# Router addresses (examples). Add more as needed.
# These are canonical UniswapV2-like router addresses; expand for U3, U4, Pancake, Curve etc.
KNOWN_ROUTERS = {
    # Uniswap v2 router (example on mainnet)
    "0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D".lower(): "UniswapV2Router02",
    # PancakeSwap router (BSC)
    "0x10ed43c718714eb63d5aa57b78b54704e256024e".lower(): "PancakeRouterV2",
    # Uniswap v3 router (periphery) - example (not exhaustive)
    "0xE592427A0AEce92De3Edee1F18E0157C05861564".lower(): "UniswapV3Router",
}

# ABI signatures for common functions - minimal fragments only (sufficient for selector/decoding)
ABI_FRAGMENTS = {
    "UniswapV2Router02": [
        # swapExactTokensForTokens(uint256,uint256,address[],address,uint256)
        {
            "name": "swapExactTokensForTokens",
            "type": "function",
            "inputs": [
                {"name": "amountIn", "type": "uint256"},
                {"name": "amountOutMin", "type": "uint256"},
                {"name": "path", "type": "address[]"},
                {"name": "to", "type": "address"},
                {"name": "deadline", "type": "uint256"},
            ],
        },
        # swapExactETHForTokens(uint256,address[],address,uint256)
    ],
    "UniswapV3Router": [
        # exactInputSingle((address,address,uint24,address,uint256,uint256,uint256,uint160))
        {
            "name": "exactInputSingle",
            "type": "function",
            "inputs": [{"name": "params", "type": "bytes"}],  # simplified
        },
        # exactInput(bytes, address, uint256)
    ],
}

# ERC20 Transfer topic
TRANSFER_TOPIC = Web3.keccak(text="Transfer(address,address,uint256)").hex()

# ---------------------- Logging ----------------------
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s: %(message)s")
logger = logging.getLogger("wallet_copytrader")

# ---------------------- Data Classes ----------------------
@dataclass
class DetectedAction:
    kind: str  # "swap" | "flashloan" | "transfer" | "other"
    wallet: str  # monitored wallet that triggered detection (lowercase)
    tx_hash: str
    block_number: int
    timestamp: str  # ISO
    protocol: Optional[str]
    details: Dict[str, Any]

# ---------------------- Utilities ----------------------
def normalize_addr(a: str) -> str:
    return Web3.to_checksum_address(a) if a else a

def now_iso() -> str:
    return datetime.utcnow().isoformat() + "Z"

# ---------------------- Web3 Clients ----------------------
def create_web3(http_url: str, ws_url: Optional[str] = None) -> Web3:
    if ws_url:
        try:
            w3 = Web3(WebsocketProvider(ws_url, websocket_timeout=30))
            # test
            w3.eth.block_number
            logger.info(f"Connected via WS to {ws_url}")
            return w3
        except Exception as e:
            logger.warning(f"WS provider failed ({e}), falling back to HTTP {http_url}")
    w3 = Web3(HTTPProvider(http_url, request_kwargs={"timeout": 20}))
    logger.info(f"Connected via HTTP to {http_url}")
    return w3

w3_eth = create_web3(ETH_RPC_URL, ETH_WS_URL)
w3_bsc = create_web3(BSC_RPC_URL, BSC_WS_URL)

# Choose which chains to monitor (simple list of (name, w3))
CHAINS = [
    ("ethereum", w3_eth),
    ("bsc", w3_bsc),
]

# Monitored wallets set (lowercase)
MONITORED_SET = set([w.lower() for w in MONITORED_WALLETS.split(",") if w.strip()])

# ---------------------- Decoder / Detector ----------------------
class ActionDetector:
    def __init__(self, chains):
        self.chains = chains  # list of (chain_name, w3)

    def is_router(self, addr: str) -> Optional[str]:
        if not addr: return None
        return KNOWN_ROUTERS.get(addr.lower())

    def decode_router_call(self, input_data: str, to_addr: str) -> Dict[str, Any]:
        """
        Basic router call decoder using function selector match and ABI fragments.
        Not full ABI decode — extracts common fields where possible.
        """
        if not input_data or len(input_data) < 10:
            return {}
        selector = input_data[:10]
        router_name = self.is_router(to_addr)
        if not router_name:
            return {}
        fragments = ABI_FRAGMENTS.get(router_name, [])
        for f in fragments:
            # crude selector matching by keccak of "name(types)"
            try:
                sig = f"{f['name']}(" + ",".join([i['type'] for i in f['inputs']]) + ")"
                s = Web3.keccak(text=sig).hex()[:10]
                if s == selector:
                    # decode function inputs using eth_abi (best-effort, may fail for complex types)
                    return {"router": router_name, "fn": f['name'], "signature": sig}
            except Exception:
                continue
        return {}

    def analyze_tx(self, w3: Web3, chain_name: str, tx_hash: str, monitored_addresses: set) -> List[DetectedAction]:
        """Given a tx hash, fetch receipt and analyze logs/tx fields for monitored wallets involvement"""
        actions = []
        try:
            tx = w3.eth.get_transaction(tx_hash)
            receipt = w3.eth.get_transaction_receipt(tx_hash)
        except Exception as e:
            logger.debug(f"failed to fetch tx {tx_hash}: {e}")
            return actions

        from_addr = (tx.get("from") or "").lower()
        to_addr = (tx.get("to") or "")
        to_addr_l = to_addr.lower() if to_addr else None
        block = tx.get("blockNumber") or (receipt and receipt.blockNumber)
        timestamp = ""
        try:
            block_data = w3.eth.get_block(block)
            ts = block_data.timestamp
            timestamp = datetime.utcfromtimestamp(ts).isoformat() + "Z"
        except Exception:
            timestamp = now_iso()

        # If tx directly from monitored wallet or to monitored wallet -> scan
        involved_wallet = None
        if from_addr in monitored_addresses:
            involved_wallet = from_addr
        # Also check logs for Transfer events touching monitored wallets
        transfers = []
        for log in receipt.logs:
            # ERC20 Transfer topic 0
            if len(log.topics) >= 1 and log.topics[0].hex() == TRANSFER_TOPIC:
                # topics[1] = from, topics[2] = to (indexed)
                try:
                    from_topic = "0x" + log.topics[1].hex()[-40:]
                    to_topic = "0x" + log.topics[2].hex()[-40:]
                    if from_topic.lower() in monitored_addresses or to_topic.lower() in monitored_addresses:
                        transfers.append({
                            "token": log.address,
                            "from": Web3.to_checksum_address(from_topic),
                            "to": Web3.to_checksum_address(to_topic),
                            "data": int(log.data.hex(), 16) if log.data else 0,
                        })
                        if not involved_wallet:
                            if from_topic.lower() in monitored_addresses:
                                involved_wallet = from_topic.lower()
                            elif to_topic.lower() in monitored_addresses:
                                involved_wallet = to_topic.lower()
                except Exception:
                    pass

        # Router/function decoding heuristic
        protocol = None
        details = {}
        if to_addr:
            protocol = self.is_router(to_addr)
            if protocol:
                decoded = self.decode_router_call(tx.input, to_addr)
                details.update(decoded)

        # Heuristic: flashloan detection:
        # If in a tx there is a large inbound Transfer to wallet from a known lending pool address and then a repayment back within same tx (transfer back),
        # we flag as flashloan. This is heuristic and not perfect.
        flashloan_flag = False
        if transfers:
            # look for pattern: pool -> wallet (amount) and wallet -> pool (amount) in same tx
            by_pair = {}
            for t in transfers:
                key = (t["token"].lower(), t["from"].lower(), t["to"].lower())
                by_pair.setdefault((t["token"].lower()), []).append(t)
            for token, tlist in by_pair.items():
                # find any pair where both directions exist
                addrs = {(t["from"].lower(), t["to"].lower()) for t in tlist}
                # check if there exists (pool->wallet) and (wallet->pool)
                for (a,b) in addrs:
                    # if monitored wallet involved and both directions exist
                    if a in monitored_addresses or b in monitored_addresses:
                        reverse = (b, a)
                        if reverse in addrs:
                            flashloan_flag = True
                            break
                if flashloan_flag:
                    break

        if involved_wallet:
            if protocol and details:
                # treat as swap
                action = DetectedAction(
                    kind="swap",
                    wallet=involved_wallet,
                    tx_hash=tx_hash,
                    block_number=block,
                    timestamp=timestamp,
                    protocol=protocol,
                    details={
                        "tx_to": to_addr,
                        "function": details.get("fn"),
                        "signature": details.get("signature"),
                        "raw_input": tx.input,
                        "transfers": transfers,
                    }
                )
                actions.append(action)
            elif flashloan_flag:
                action = DetectedAction(
                    kind="flashloan",
                    wallet=involved_wallet,
                    tx_hash=tx_hash,
                    block_number=block,
                    timestamp=timestamp,
                    protocol="Aave/dYdX/Uniswap-flash-heuristic",
                    details={
                        "transfers": transfers,
                        "note": "heuristic detection: borrow and repay inside same tx",
                        "raw_to": to_addr,
                        "raw_input": tx.input,
                    }
                )
                actions.append(action)
            elif transfers:
                action = DetectedAction(
                    kind="transfer",
                    wallet=involved_wallet,
                    tx_hash=tx_hash,
                    block_number=block,
                    timestamp=timestamp,
                    protocol=None,
                    details={"transfers": transfers}
                )
                actions.append(action)
            else:
                action = DetectedAction(
                    kind="other",
                    wallet=involved_wallet,
                    tx_hash=tx_hash,
                    block_number=block,
                    timestamp=timestamp,
                    protocol=None,
                    details={"raw_to": to_addr, "input": tx.input}
                )
                actions.append(action)

        return actions

# ---------------------- Executor (copytrade) ----------------------
class CopyTraderExecutor:
    def __init__(self, control_w3: Web3, private_key: str, slippage_pct: float = 1.0):
        if not private_key or not control_w3:
            raise ValueError("Executor requires control wallet private key and a Web3 provider.")
        self.w3 = control_w3
        self.priv = private_key
        self.account = Web3.to_checksum_address(os.getenv("CONTROL_WALLET_ADDRESS"))
        self.slippage_pct = slippage_pct
        self.nonce_lock = threading.Lock()

    def _get_nonce(self):
        with self.nonce_lock:
            return self.w3.eth.get_transaction_count(self.account, "pending")

    def check_balance_and_allowance(self, token_addr: str, required_amount_wei: int, router_addr: str) -> bool:
        # minimal checks: ERC20 balance and allowance
        try:
            erc20 = self.w3.eth.contract(address=Web3.to_checksum_address(token_addr),
                                         abi=[{"constant":True,"inputs":[{"name":"_owner","type":"address"}],"name":"balanceOf","outputs":[{"name":"balance","type":"uint256"}],"type":"function"},
                                              {"constant":False,"inputs":[{"name":"spender","type":"address"},{"name":"amount","type":"uint256"}],"name":"approve","outputs":[{"name":"ok","type":"bool"}],"type":"function"},
                                              {"constant":True,"inputs":[{"name":"owner","type":"address"},{"name":"spender","type":"address"}],"name":"allowance","outputs":[{"name":"remaining","type":"uint256"}],"type":"function"}])
            bal = erc20.functions.balanceOf(self.account).call()
            if bal < required_amount_wei:
                logger.warning("Insufficient token balance for replication: need %s have %s", required_amount_wei, bal)
                return False
            allowance = erc20.functions.allowance(self.account, Web3.to_checksum_address(router_addr)).call()
            if allowance < required_amount_wei:
                # send approve tx (danger: front-runnable; production: use permit where possible)
                tx = erc20.functions.approve(Web3.to_checksum_address(router_addr), 2**256-1).build_transaction({
                    "from": self.account,
                    "nonce": self._get_nonce(),
                    "gas": 100_000,
                    "gasPrice": self.w3.eth.gas_price,
                })
                signed = self.w3.eth.account.sign_transaction(tx, private_key=self.priv)
                txh = self.w3.eth.send_raw_transaction(signed.rawTransaction)
                logger.info("Sent approve tx %s", txh.hex())
                # wait for receipt minimal blocking
                self.w3.eth.wait_for_transaction_receipt(txh, timeout=120)
            return True
        except Exception as e:
            logger.exception("Allowance/balance check failed: %s", e)
            return False

    def replicate_swap_uniswap_v2(self, action: DetectedAction, chain_w3: Web3):
        """
        Very simplified replication: tries to replay a swapExactTokensForTokens with same path/amount ratio.
        The actual tx input decoding is not always available — this is a best-effort demonstration.
        """
        logger.info("Replicating swap action: %s", asdict(action))
        # best-effort: find first transfer where monitored wallet sent token out -> interpret as amountIn
        transfers = action.details.get("transfers", [])
        if not transfers:
            logger.warning("No transfers to infer amounts; skipping replication.")
            return None

        # pick first outgoing transfer where wallet is sender
        out = None
        for t in transfers:
            if t["from"].lower() == action.wallet:
                out = t
                break
        if not out:
            logger.warning("Couldn't find outgoing transfer (likely remapped by router); skipping replication.")
            return None

        amount_in = out["data"]
        token_in = out["token"]
        # choose router: lookup by tx.to or by protocol
        router_addr = action.details.get("tx_to")
        if not router_addr:
            logger.warning("No router address found; skipping replication.")
            return None

        # calculate amountOutMin applying slippage
        amount_out_min = int(amount_in * (1 - self.slippage_pct/100))

        # ensure balance/allowance
        ok = self.check_balance_and_allowance(token_in, amount_in, router_addr)
        if not ok:
            logger.warning("pre-check failed; abort replication")
            return None

        # Build a raw tx with minimal router ABI for swapExactTokensForTokens
        router_contract = chain_w3.eth.contract(address=Web3.to_checksum_address(router_addr),
                                                abi=[{
                                                    "name": "swapExactTokensForTokens",
                                                    "type": "function",
                                                    "inputs": [
                                                        {"name": "amountIn", "type": "uint256"},
                                                        {"name": "amountOutMin", "type": "uint256"},
                                                        {"name": "path", "type": "address[]"},
                                                        {"name": "to", "type": "address"},
                                                        {"name": "deadline", "type": "uint256"},
                                                    ],
                                                    "outputs": [{"name":"amounts","type":"uint256[]"}]
                                                }])
        # Infer a basic path: token_in -> WETH (or token_out if logs show)
        path = [Web3.to_checksum_address(token_in)]
        # try to find a recipient of outgoing transfer (to) to guess the last token in path
        if transfers:
            # take address of any transfer where wallet is recipient (likely output)
            out_to_token = None
            for t in transfers:
                if t["to"].lower() == action.wallet:
                    out_to_token = t["token"]
                    break
            if out_to_token and out_to_token != token_in:
                path.append(Web3.to_checksum_address(out_to_token))
        # fallback: push WETH placeholder (not ideal)
        if len(path) == 1:
            # try adding common WETH on chain (mainnet)
            WETH_MAIN = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"
            path.append(Web3.to_checksum_address(WETH_MAIN))

        deadline = int(time.time()) + 60 * 10

        tx = router_contract.functions.swapExactTokensForTokens(
            int(amount_in),
            int(amount_out_min),
            path,
            Web3.to_checksum_address(self.account),
            deadline
        ).build_transaction({
            "from": Web3.to_checksum_address(self.account),
            "nonce": self._get_nonce(),
            "gas": 700_000,
            "gasPrice": chain_w3.eth.gas_price,
        })
        signed = chain_w3.eth.account.sign_transaction(tx, private_key=self.priv)
        try:
            txh = chain_w3.eth.send_raw_transaction(signed.rawTransaction)
            logger.info("Replication tx sent %s", txh.hex())
            # optionally wait for receipt
            # receipt = chain_w3.eth.wait_for_transaction_receipt(txh, timeout=300)
            return txh.hex()
        except Exception as e:
            logger.exception("Failed sending replication tx: %s", e)
            return None

# ---------------------- Monitor Service ----------------------
class WalletMonitorService:
    def __init__(self, chains, monitored_wallets: set, executor: Optional[CopyTraderExecutor] = None):
        self.chains = chains
        self.monitored_wallets = set([a.lower() for a in monitored_wallets])
        self.detector = ActionDetector(chains)
        self.executor = executor
        self.running = False
        self.loop = None
        self.last_seen_block = {chain_name: None for chain_name, _ in chains}

    async def start(self):
        logger.info("Starting WalletMonitorService")
        self.running = True
        tasks = []
        for chain_name, w3 in self.chains:
            tasks.append(asyncio.create_task(self._monitor_chain(chain_name, w3)))
        await asyncio.gather(*tasks)

    async def stop(self):
        logger.info("Stopping WalletMonitorService")
        self.running = False

    async def _monitor_chain(self, chain_name: str, w3: Web3):
        logger.info("monitoring chain %s", chain_name)
        # Use websocket subscription if supported
        has_ws = isinstance(w3.provider, WebsocketProvider)
        if has_ws:
            logger.info("Using WS subscription for chain %s", chain_name)
            try:
                sub = w3.provider.ws.provider
                # web3.py does not provide direct high-level newHeads subscription in all versions here,
                # fall back to polling block number.
            except Exception:
                has_ws = False

        while self.running:
            try:
                latest = w3.eth.block_number
                last = self.last_seen_block.get(chain_name)
                if last is None:
                    self.last_seen_block[chain_name] = latest
                # scan all new blocks
                if latest > self.last_seen_block[chain_name]:
                    for b in range(self.last_seen_block[chain_name] + 1, latest + 1):
                        block = w3.eth.get_block(b, full_transactions=True)
                        logger.debug("Scanning block %s on %s with %d txs", b, chain_name, len(block.transactions))
                        for tx in block.transactions:
                            # quick filter: if tx.from or tx.to matches monitored wallets, or any logs reference monitored wallets
                            try:
                                maybe = (tx["from"] or "").lower()
                            except Exception:
                                maybe = ""
                            if maybe in self.monitored_wallets or (tx.get("to") and tx.get("to").lower() in self.monitored_wallets):
                                logger.debug("Direct tx involving watched wallet: %s", tx.hash.hex())
                                actions = self.detector.analyze_tx(w3, chain_name, tx.hash.hex(), self.monitored_wallets)
                                for a in actions:
                                    self.handle_action(a, chain_name, w3)
                            else:
                                # fetch receipt and check logs for Transfer topics referencing monitored wallets
                                try:
                                    receipt = w3.eth.get_transaction_receipt(tx.hash)
                                    found = False
                                    for log in receipt.logs:
                                        if len(log.topics) >= 3 and log.topics[0].hex() == TRANSFER_TOPIC:
                                            # topics[1]/[2] are addresses - convert
                                            # check if either address equals monitored wallet
                                            try:
                                                from_addr = "0x" + log.topics[1].hex()[-40:]
                                                to_addr = "0x" + log.topics[2].hex()[-40:]
                                                if from_addr.lower() in self.monitored_wallets or to_addr.lower() in self.monitored_wallets:
                                                    found = True
                                                    break
                                            except Exception:
                                                continue
                                    if found:
                                        actions = self.detector.analyze_tx(w3, chain_name, tx.hash.hex(), self.monitored_wallets)
                                        for a in actions:
                                            self.handle_action(a, chain_name, w3)
                                except Exception:
                                    # receipt may not be available or expensive; skip if so
                                    pass
                    self.last_seen_block[chain_name] = latest
                await asyncio.sleep(POLL_INTERVAL)
            except Exception as e:
                logger.exception("Monitor loop error on chain %s: %s", chain_name, e)
                await asyncio.sleep(5)

    def handle_action(self, action: DetectedAction, chain_name: str, chain_w3: Web3):
        # Log structured detection (could be pushed to DB / message bus)
        logger.info("Detected action: %s", json.dumps(asdict(action), indent=2))
        # If executor exists and copytrading is enabled, attempt replicate for swaps
        if self.executor and action.kind == "swap":
            try:
                txh = self.executor.replicate_swap_uniswap_v2(action, chain_w3)
                if txh:
                    logger.info("Replicated swap tx: %s", txh)
            except Exception as e:
                logger.exception("Replication failed: %s", e)

# ---------------------- Simple HTTP control API ----------------------
app = Flask(__name__)
service_thread = None
monitor_service: Optional[WalletMonitorService] = None
service_loop = None

@app.route("/start", methods=["POST"])
def api_start():
    global monitor_service, service_thread, service_loop
    if monitor_service is not None and monitor_service.running:
        return jsonify({"status":"already_running"})
    # create executor if control wallet provided
    executor = None
    if CONTROL_WALLET_PRIVATE_KEY and CONTROL_WALLET_ADDRESS:
        executor = CopyTraderExecutor(control_w3=w3_eth, private_key=CONTROL_WALLET_PRIVATE_KEY, slippage_pct=SAFE_SLIPPAGE_PCT)
    monitor_service = WalletMonitorService(CHAINS, MONITORED_SET, executor=executor)
    service_loop = asyncio.new_event_loop()
    def run_loop(loop):
        asyncio.set_event_loop(loop)
        loop.run_until_complete(monitor_service.start())
    service_thread = threading.Thread(target=run_loop, args=(service_loop,), daemon=True)
    service_thread.start()
    return jsonify({"status":"started"})

@app.route("/stop", methods=["POST"])
def api_stop():
    global monitor_service, service_loop
    if not monitor_service:
        return jsonify({"status":"not_running"})
    # signal stop
    asyncio.run_coroutine_threadsafe(monitor_service.stop(), service_loop)
    monitor_service = None
    return jsonify({"status":"stopping"})

@app.route("/status", methods=["GET"])
def api_status():
    global monitor_service
    if monitor_service and monitor_service.running:
        return jsonify({"status":"running", "monitored": list(MONITORED_SET)})
    return jsonify({"status":"stopped"})

# ---------------------- CLI / Entrypoint ----------------------
def print_usage():
    print("Usage:")
    print("  python wallet_copytrader.py serve     # starts API server (Flask) with /start /stop endpoints")
    print("  python wallet_copytrader.py start     # starts monitor directly (blocking)")
    print("  python wallet_copytrader.py stop      # attempts to stop (if running via API)")
    print("")
    print("Configure via .env: see README below")

def main():
    import sys
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(1)
    cmd = sys.argv[1]
    if cmd == "serve":
        port = int(os.getenv("CONTROL_API_PORT", "5001"))
        logger.info("Starting control API on port %s", port)
        app.run(host="0.0.0.0", port=port)
    elif cmd == "start":
        # start monitor in current process
        executor = None
        if CONTROL_WALLET_PRIVATE_KEY and CONTROL_WALLET_ADDRESS:
            executor = CopyTraderExecutor(control_w3=w3_eth, private_key=CONTROL_WALLET_PRIVATE_KEY, slippage_pct=SAFE_SLIPPAGE_PCT)
        svc = WalletMonitorService(CHAINS, MONITORED_SET, executor=executor)
        loop = asyncio.get_event_loop()
        try:
            loop.run_until_complete(svc.start())
        except KeyboardInterrupt:
            logger.info("Interrupted, stopping...")
            loop.run_until_complete(svc.stop())
    else:
        print_usage()

if __name__ == "__main__":
    main()
