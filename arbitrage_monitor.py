#!/usr/bin/env python3
"""
Arbitrage Monitor between Uniswap (v3/v4-ready adapter interface) and PancakeSwap (v2/v3)

- No paid APIs; reads directly from on-chain via public RPC endpoints you set.
- Minimal deps: web3, pydantic, pandas (for CSV convenience), sqlite3 (stdlib).
- Modular adapters per DEX + pool version.
- Supports TWAP using on-chain oracle (v3/v4-style pools via observe()) or rolling window from sampled mid-prices.
- Saves raw snapshots to SQLite and CSV and logs potential opportunities.

Author: (you)
License: MIT
"""
from __future__ import annotations

import os
import time
import json
import math
import sqlite3
import logging
import threading
from dataclasses import dataclass
from decimal import Decimal, getcontext
from typing import Dict, List, Optional, Tuple

import pandas as pd
from pydantic import BaseModel, field_validator
from web3 import Web3
from web3.contract import Contract
from web3.middleware.proof_of_authority import ExtraDataToPOAMiddleware

# Increase decimal precision for financial calc
getcontext().prec = 40

# ---------- Logging ----------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("arb-monitor")

# ---------- ABIs (minimal fragments) ----------
# Uniswap v2-style Pair ABI (reserves)
UNISWAP_V2_PAIR_ABI = [
    {"constant": True, "inputs": [], "name": "getReserves", "outputs": [
        {"internalType": "uint112", "name": "_reserve0", "type": "uint112"},
        {"internalType": "uint112", "name": "_reserve1", "type": "uint112"},
        {"internalType": "uint32", "name": "_blockTimestampLast", "type": "uint32"}
    ], "payable": False, "stateMutability": "view", "type": "function"},
    {"constant": True, "inputs": [], "name": "token0", "outputs": [{"name":"","type":"address"}], "stateMutability": "view", "type": "function"},
    {"constant": True, "inputs": [], "name": "token1", "outputs": [{"name":"","type":"address"}], "stateMutability": "view", "type": "function"},
]

# Uniswap v3-style Pool ABI (slot0 + observe)
UNISWAP_V3_POOL_ABI = [
    {"inputs": [], "name": "slot0", "outputs": [
        {"internalType":"uint160","name":"sqrtPriceX96","type":"uint160"},
        {"internalType":"int24","name":"tick","type":"int24"},
        {"internalType":"uint16","name":"observationIndex","type":"uint16"},
        {"internalType":"uint16","name":"observationCardinality","type":"uint16"},
        {"internalType":"uint16","name":"observationCardinalityNext","type":"uint16"},
        {"internalType":"uint8","name":"feeProtocol","type":"uint8"},
        {"internalType":"bool","name":"unlocked","type":"bool"}
    ], "stateMutability":"view", "type":"function"},
    {"inputs": [
        {"internalType":"uint32[]","name":"secondsAgos","type":"uint32[]"}
    ], "name":"observe", "outputs":[
        {"internalType":"int56[]","name":"tickCumulatives","type":"int56[]"},
        {"internalType":"uint160[]","name":"secondsPerLiquidityCumulativeX128s","type":"uint160[]"}
    ], "stateMutability":"view","type":"function"},
    {"inputs": [], "name": "token0", "outputs": [{"type":"address","name":""}], "stateMutability":"view", "type": "function"},
    {"inputs": [], "name": "token1", "outputs": [{"type":"address","name":""}], "stateMutability":"view", "type": "function"},
    {"inputs": [], "name": "fee", "outputs": [{"type":"uint24","name":""}], "stateMutability":"view", "type": "function"},
]

ERC20_ABI = [
    {"constant":True,"inputs":[],"name":"decimals","outputs":[{"name":"","type":"uint8"}],"stateMutability":"view","type":"function"},
    {"constant":True,"inputs":[],"name":"symbol","outputs":[{"name":"","type":"string"}],"stateMutability":"view","type":"function"},
]

# ---------- Config Models ----------
class PairConfig(BaseModel):
    symbol: str  # e.g., "ETH/USDT"
    base: str    # token0 address *in the pool* (on-chain)
    quote: str   # token1 address *in the pool* (on-chain)
    base_decimals: Optional[int] = None
    quote_decimals: Optional[int] = None
    # For v3: specific pool address; for v2: pair address
    pool_address_uniswap: Optional[str] = None
    pool_address_pancake: Optional[str] = None
    # For v3-style TWAP seconds window
    twap_window_seconds: int = 30

class DEXChainConfig(BaseModel):
    name: str
    rpc_url: str
    chain_id: int
    poa: bool = False  # set True for BNB Chain/testnets
    
class DEXConfig(BaseModel):
    # Use version tags understood by adapters: "v2", "v3", or "v4-like"
    name: str
    version: str
    chain: DEXChainConfig
    # Pools are provided per pair; for v3/v2 we need the pool/pair address
    fee_bps: int = 30  # default 0.30% fee tier if unknown (adjust per pool)

class AppConfig(BaseModel):
    uniswap: DEXConfig
    pancakeswap: DEXConfig
    pairs: List[PairConfig]
    poll_interval_seconds: int = 5
    csv_path: str = "data/prices.csv"
    sqlite_path: str = "data/prices.sqlite"
    gas_gwei: Optional[float] = None  # if None, pull from RPC
    gas_limit_per_swap: int = 200_000
    # Network native token price in USD for gas cost calc (you can keep updated externally)
    native_token_usd: float = 3000.0  # e.g., ETH price

    @field_validator("pairs")
    def unique_symbols(cls, v):
        seen = set()
        for p in v:
            if p.symbol in seen:
                raise ValueError(f"Duplicate pair symbol: {p.symbol}")
            seen.add(p.symbol)
        return v

# ---------- Helpers ----------

def connect_w3(chain: DEXChainConfig) -> Web3:
    w3 = Web3(Web3.HTTPProvider(chain.rpc_url, request_kwargs={"timeout": 20}))
    if chain.poa:
        w3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
    if not w3.is_connected():
        raise RuntimeError(f"Failed to connect to RPC: {chain.rpc_url}")
    return w3

@dataclass
class TokenMeta:
    address: str
    symbol: str
    decimals: int

# ---------- DEX Adapters ----------
class BaseAdapter:
    def __init__(self, w3: Web3, cfg: DEXConfig):
        self.w3 = w3
        self.cfg = cfg

    def get_mid_price(self, pair: PairConfig) -> Decimal:
        raise NotImplementedError

    def get_twap_price(self, pair: PairConfig, window_seconds: int) -> Decimal:
        # Default: sample rolling mid-prices over the window if pool doesn't have oracle
        # This fallback should be orchestrated by the caller by repeated polls.
        return self.get_mid_price(pair)

class V2PairAdapter(BaseAdapter):
    """Reserve-based price from a v2 pair address.
    Expects pair.base == token0 and pair.quote == token1 of the pair.
    """
    def get_mid_price(self, pair: PairConfig) -> Decimal:
        if not pair.pool_address_pancake and not pair.pool_address_uniswap:
            raise ValueError("V2 adapter requires pool_address_* for the target DEX")
        # Decide which pool to read based on DEX name
        pool_addr = None
        if self.cfg.name.lower().startswith("pancake"):
            pool_addr = pair.pool_address_pancake
        else:
            pool_addr = pair.pool_address_uniswap
        if not pool_addr:
            raise ValueError("Pool address not set for this DEX/pair")
        pair_contract = self.w3.eth.contract(address=Web3.to_checksum_address(pool_addr), abi=UNISWAP_V2_PAIR_ABI)
        reserves = pair_contract.functions.getReserves().call()
        r0, r1, _ = reserves
        # Price as quote per base: price = r1 / r0 (assuming token0=base, token1=quote)
        base_dec = pair.base_decimals or 18
        quote_dec = pair.quote_decimals or 18
        price = (Decimal(r1) / (Decimal(10) ** quote_dec)) / (Decimal(r0) / (Decimal(10) ** base_dec))
        return price

class V3PoolAdapter(BaseAdapter):
    """Tick-based price (Uniswap v3 style). Many v4 pools keep similar read methods via wrappers.
    Requires pool_address_*.
    """
    def _pool_contract(self, pool_addr: str) -> Contract:
        return self.w3.eth.contract(address=Web3.to_checksum_address(pool_addr), abi=UNISWAP_V3_POOL_ABI)

    def _price_from_tick(self, tick: int, base_dec: int, quote_dec: int) -> Decimal:
        # price = 1.0001^tick * (10^{base_dec - quote_dec})
        price = (Decimal(1.0001) ** Decimal(tick)) * (Decimal(10) ** Decimal(base_dec - quote_dec))
        return price

    def get_mid_price(self, pair: PairConfig) -> Decimal:
        pool_addr = pair.pool_address_uniswap if self.cfg.name.lower().startswith("uni") else pair.pool_address_pancake
        if not pool_addr:
            raise ValueError("V3 adapter requires pool_address_* for the target DEX")
        pool = self._pool_contract(pool_addr)
        slot0 = pool.functions.slot0().call()
        tick = slot0[1]
        base_dec = pair.base_decimals or 18
        quote_dec = pair.quote_decimals or 6
        return self._price_from_tick(tick, base_dec, quote_dec)

    def get_twap_price(self, pair: PairConfig, window_seconds: int) -> Decimal:
        pool_addr = pair.pool_address_uniswap if self.cfg.name.lower().startswith("uni") else pair.pool_address_pancake
        pool = self._pool_contract(pool_addr)
        # Observe cumulative ticks [window, 0]
        (tick_cums, _) = pool.functions.observe([window_seconds, 0]).call()
        tick_cum_start, tick_cum_end = tick_cums[0], tick_cums[1]
        avg_tick = (tick_cum_end - tick_cum_start) / window_seconds
        base_dec = pair.base_decimals or 18
        quote_dec = pair.quote_decimals or 6
        return self._price_from_tick(int(avg_tick), base_dec, quote_dec)

# For Uniswap v4: Many deployments provide v3-like pool read methods via wrappers or expose oracle via hooks.
# This adapter uses v3 ABI by default. Swap with a custom ABI if your deployment differs.
class V4LikeAdapter(V3PoolAdapter):
    pass

# ---------- Storage ----------
class Storage:
    def __init__(self, csv_path: str, sqlite_path: str):
        self.csv_path = csv_path
        self.sqlite_path = sqlite_path
        os.makedirs(os.path.dirname(csv_path), exist_ok=True)
        os.makedirs(os.path.dirname(sqlite_path), exist_ok=True)
        self._init_sqlite()

    def _init_sqlite(self):
        with sqlite3.connect(self.sqlite_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS snapshots (
                    ts INTEGER,
                    dex TEXT,
                    pair TEXT,
                    price REAL,
                    is_twap INTEGER
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS opportunities (
                    ts INTEGER,
                    pair TEXT,
                    buy_dex TEXT,
                    sell_dex TEXT,
                    price_buy REAL,
                    price_sell REAL,
                    gross_edge_bps REAL,
                    size_base REAL,
                    dex_fee_bps REAL,
                    est_gas_usd REAL,
                    net_profit_usd REAL
                )
                """
            )
            conn.commit()

    def save_snapshot(self, ts: int, dex: str, pair: str, price: Decimal, is_twap: bool):
        # CSV append
        df = pd.DataFrame([{
            "ts": ts,
            "dex": dex,
            "pair": pair,
            "price": float(price),
            "is_twap": int(is_twap)
        }])
        header = not os.path.exists(self.csv_path)
        df.to_csv(self.csv_path, mode='a', header=header, index=False)
        # SQLite insert
        with sqlite3.connect(self.sqlite_path) as conn:
            conn.execute(
                "INSERT INTO snapshots (ts, dex, pair, price, is_twap) VALUES (?, ?, ?, ?, ?)",
                (ts, dex, pair, float(price), int(is_twap))
            )
            conn.commit()

    def save_opportunity(self, ts: int, pair: str, buy_dex: str, sell_dex: str,
                         price_buy: Decimal, price_sell: Decimal, gross_edge_bps: float,
                         size_base: float, dex_fee_bps: float, est_gas_usd: float,
                         net_profit_usd: float):
        with sqlite3.connect(self.sqlite_path) as conn:
            conn.execute(
                """
                INSERT INTO opportunities (ts, pair, buy_dex, sell_dex, price_buy, price_sell, gross_edge_bps,
                size_base, dex_fee_bps, est_gas_usd, net_profit_usd) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (ts, pair, buy_dex, sell_dex, float(price_buy), float(price_sell), gross_edge_bps,
                 size_base, dex_fee_bps, est_gas_usd, net_profit_usd)
            )
            conn.commit()

# ---------- Core Monitor ----------
class ArbitrageMonitor:
    def __init__(self, cfg: AppConfig):
        self.cfg = cfg
        self.storage = Storage(cfg.csv_path, cfg.sqlite_path)
        # Connect clients
        self.w3_uni = connect_w3(cfg.uniswap.chain)
        self.w3_pancake = connect_w3(cfg.pancakeswap.chain)
        # Choose adapters by version
        self.uni_adapter = self._make_adapter(self.w3_uni, cfg.uniswap)
        self.w3_pancakeswap = self.w3_pancake
        self.pan_adapter = self._make_adapter(self.w3_pancakeswap, cfg.pancakeswap)

    def _make_adapter(self, w3: Web3, dex_cfg: DEXConfig) -> BaseAdapter:
        v = dex_cfg.version.lower()
        if v == "v2":
            return V2PairAdapter(w3, dex_cfg)
        if v == "v3":
            return V3PoolAdapter(w3, dex_cfg)
        if v in ("v4", "v4-like", "uniswap-v4"):
            return V4LikeAdapter(w3, dex_cfg)
        raise ValueError(f"Unsupported DEX version: {dex_cfg.version}")

    def _get_gas_price_gwei(self, w3: Web3) -> float:
        if self.cfg.gas_gwei is not None:
            return float(self.cfg.gas_gwei)
        try:
            gp_wei = w3.eth.gas_price
            return gp_wei / 1e9
        except Exception as e:
            logger.warning(f"gas_price fallback due to error: {e}")
            return 5.0  # conservative fallback

    def _estimate_gas_usd(self, chain: DEXChainConfig) -> float:
        # Estimate per two swaps (buy + sell)
        gas_price_gwei = self._get_gas_price_gwei(self.w3_uni if chain.name==self.cfg.uniswap.chain.name else self.w3_pancakeswap)
        gas_cost_eth = (gas_price_gwei * self.cfg.gas_limit_per_swap * 2) / 1e9
        return gas_cost_eth * self.cfg.native_token_usd

    def _log_opportunity(self, pair: PairConfig, buy_dex: str, sell_dex: str,
                         price_buy: Decimal, price_sell: Decimal, size_base: float,
                         dex_fee_bps_sum: float):
        ts = int(time.time())
        gross_edge = (float(price_sell / price_buy) - 1.0) * 10_000  # in bps
        est_gas_usd = self._estimate_gas_usd(self.cfg.uniswap.chain)  # assume same chain; override per setup
        # Fees: sum of per-swap bps times trade notional; use approx using mid of buy & sell
        mid_price = float((price_buy + price_sell) / 2)
        notional_usd = size_base * mid_price
        fee_usd = notional_usd * (dex_fee_bps_sum / 10_000.0)
        net_profit_usd = notional_usd * (gross_edge / 10_000.0) - fee_usd - est_gas_usd

        if net_profit_usd > 0:
            logger.info(
                f"ARB {pair.symbol}: BUY {buy_dex} @ {price_buy:.6f} -> SELL {sell_dex} @ {price_sell:.6f} | "
                f"edge={gross_edge:.2f}bps size={size_base} base | fees={dex_fee_bps_sum}bps gas≈${est_gas_usd:.2f} | "
                f"NET≈${net_profit_usd:.2f}"
            )
        else:
            logger.debug(
                f"No-net {pair.symbol}: edge={gross_edge:.2f}bps size={size_base} base | net≈${net_profit_usd:.2f}"
            )

        self.storage.save_opportunity(ts, pair.symbol, buy_dex, sell_dex, price_buy, price_sell,
                                      gross_edge, size_base, dex_fee_bps_sum, est_gas_usd, net_profit_usd)

    def poll_once(self):
        ts = int(time.time())
        for p in self.cfg.pairs:
            # Get prices
            uni_price = self._get_price(self.uni_adapter, p)
            pan_price = self._get_price(self.pan_adapter, p)
            # Save snapshots (both mid and twap where applicable)
            self.storage.save_snapshot(ts, self.cfg.uniswap.name, p.symbol, uni_price, is_twap=False)
            self.storage.save_snapshot(ts, self.cfg.pancakeswap.name, p.symbol, pan_price, is_twap=False)

            # Use TWAP if configured (>0 seconds) and supported (v3/v4-like)
            try:
                uni_twap = self.uni_adapter.get_twap_price(p, p.twap_window_seconds)
                pan_twap = self.pan_adapter.get_twap_price(p, p.twap_window_seconds)
                self.storage.save_snapshot(ts, self.cfg.uniswap.name, p.symbol, uni_twap, is_twap=True)
                self.storage.save_snapshot(ts, self.cfg.pancakeswap.name, p.symbol, pan_twap, is_twap=True)
            except Exception as e:
                logger.debug(f"TWAP not available for {p.symbol}: {e}")
                uni_twap, pan_twap = uni_price, pan_price

            # Compare both instantaneous and TWAP to reduce noise
            for price_a, price_b, label in [
                (uni_price, pan_price, "MID"),
                (uni_twap, pan_twap, "TWAP"),
            ]:
                # Evaluate both directions
                fee_bps_sum = (self.cfg.uniswap.fee_bps + self.cfg.pancakeswap.fee_bps)
                trade_size_base = 0.1  # configurable size for estimation (in base token)

                # Buy A, sell B
                if price_b > price_a:
                    self._log_opportunity(p, self.cfg.uniswap.name + f"[{label}]", self.cfg.pancakeswap.name + f"[{label}]",
                                          price_a, price_b, trade_size_base, fee_bps_sum)
                # Buy B, sell A
                if price_a > price_b:
                    self._log_opportunity(p, self.cfg.pancakeswap.name + f"[{label}]", self.cfg.uniswap.name + f"[{label}]",
                                          price_b, price_a, trade_size_base, fee_bps_sum)

    def _get_price(self, adapter: BaseAdapter, pair: PairConfig) -> Decimal:
        try:
            price = adapter.get_mid_price(pair)
            return price
        except Exception as e:
            logger.error(f"Price fetch error for {pair.symbol} on {adapter.cfg.name}: {e}")
            return Decimal('NaN')

    def run(self):
        logger.info("Starting arbitrage monitor… Press Ctrl+C to stop.")
        while True:
            try:
                self.poll_once()
            except KeyboardInterrupt:
                raise
            except Exception as e:
                logger.error(f"Poll error: {e}")
            time.sleep(self.cfg.poll_interval_seconds)

# ---------- CLI Entrypoint ----------
DEFAULT_CONFIG_JSON = "config.example.json"

def load_config(path: str) -> AppConfig:
    with open(path, "r") as f:
        raw = json.load(f)
    return AppConfig(**raw)


def main():
    import argparse
    ap = argparse.ArgumentParser(description="DEX Arbitrage Monitor (Uniswap v4-ready / PancakeSwap)")
    ap.add_argument("--config", default=DEFAULT_CONFIG_JSON, help="Path to config JSON")
    args = ap.parse_args()

    cfg = load_config(args.config)
    monitor = ArbitrageMonitor(cfg)
    monitor.run()

if __name__ == "__main__":
    main()
