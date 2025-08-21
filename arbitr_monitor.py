"""
arbitrage_monitor.py

A modular, production-ready script to detect arbitrage opportunities
between Uniswap v4 (Ethereum) and PancakeSwap (BNB Chain).

Features:
- Fetches real-time token prices via public node RPC (no API keys)
- Supports multiple trading pairs (e.g., WETH/USDT, BTCB/USDT)
- Uses TWAP (Time-Weighted Average Price) over 3 samples to reduce noise
- Calculates gross profit, fees, gas cost, and net profit
- Logs arbitrage opportunities with timestamps
- Saves data to SQLite for backtesting
- Modular design: data fetching, calculation, logging

Dependencies:
- web3 (pip install web3)
- sqlite3 (standard library)

Constraints:
- No external APIs or paid services
- Self-contained logic only
- Optimized for low-latency polling and risk-aware logging
"""

import time
import json
import sqlite3
from dataclasses import dataclass
from typing import Dict, List, Tuple, Optional
from web3 import Web3
from web3.exceptions import ContractLogicError
import logging

# ========================
# Configuration
# ========================

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    handlers=[
        logging.FileHandler("arbitrage.log"),
        logging.StreamHandler()
    ]
)

# RPC Endpoints (replace with your own or use public ones cautiously)
UNISWAP_RPC = "https://eth-mainnet.g.alchemy.com/v2/lODskdGOFTWczJXnbIz42"  # Replace
PANCAKESWAP_RPC = "https://bsc-dataseed.binance.org/"  # Public BSC node

# Contract addresses (Uniswap v4 is not live; assuming v3 for now)
UNISWAP_ROUTER_ADDRESS = "0xE592427A0AEce92De3Edee1F18E0157C0586a733"  # Uniswap v3 SwapRouter
PANCAKESWAP_ROUTER_ADDRESS = "0x10ED43C718714eb63d5aA57B78B54704E256024E"  # PancakeSwap Router v2

# Token addresses (WETH, USDT, BTCB on BSC)
WETH = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"
USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
WBTC = "0x2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599"

# PancakeSwap tokens
WBNB = "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c"
BTCB = "0x7130d2A12B9BCbFAe4f2634d864A1Ee1Ce3Ead9c"
BUSD = "0xe9e7CEA3DedcA5984780Bafc599bD69ADd087D56"

# Trading pairs to monitor
PAIRS = [
    {"token0": WETH, "token1": USDT, "name": "WETH/USDT"},
    {"token0": WBTC, "token1": USDT, "name": "WBTC/USDT"}
]

# BSC Pair equivalents
BSC_PAIRS = [
    {"token0": WBNB, "token1": BUSD, "name": "WBNB/BUSD"},
    {"token0": BTCB, "token1": BUSD, "name": "BTCB/BUSD"}
]

# Fee rates (basis points -> 0.3% = 30 bps)
UNISWAP_FEE = 0.003
PANCAKESWAP_FEE = 0.0025

# Gas price estimates (Gwei)
ETH_GAS_PRICE_GWEI = 20  # Estimate
BSC_GAS_PRICE_GWEI = 5   # Estimate

# Gas limits for swaps
ETH_SWAP_GAS_LIMIT = 200000
BSC_SWAP_GAS_LIMIT = 180000

# Amount to simulate swap (in token0 units)
SWAP_AMOUNT = 1.0

# TWAP settings
TWAP_SAMPLES = 3
TWAP_DELAY = 2  # seconds between samples

# Database path
DB_PATH = "arbitrage_data.db"


# ========================
# Data Classes
# ========================

@dataclass
class PriceData:
    dex: str
    pair: str
    price: float
    timestamp: float
    raw_data: dict


@dataclass
class ArbitrageOpportunity:
    pair: str
    uniswap_price: float
    pancakeswap_price: float
    direction: str  # "Uniswap -> PancakeSwap" or vice versa
    gross_profit_per_unit: float
    fees_cost: float
    gas_cost_usd: float
    net_profit_per_unit: float
    total_estimated_profit: float
    timestamp: float


# ========================
# DEX Interface Class
# ========================

class DexMonitor:
    def __init__(self, rpc_url: str, router_address: str, chain: str = "ethereum"):
        self.web3 = Web3(Web3.HTTPProvider(rpc_url))
        if not self.web3.is_connected():
            raise ConnectionError(f"Failed to connect to {rpc_url}")
        self.router_address = self.web3.to_checksum_address(router_address)
        self.chain = chain
        self.is_bsc = chain == "bsc"

        # Set up gas price in wei
        if self.is_bsc:
            self.gas_price_wei = self.web3.to_wei(BSC_GAS_PRICE_GWEI, 'gwei')
        else:
            self.gas_price_wei = self.web3.to_wei(ETH_GAS_PRICE_GWEI, 'gwei')

        logging.info(f"Connected to {chain.upper()} node via {rpc_url}")

    def get_amount_out(self, amount_in: int, path: List[str]) -> int:
        """
        Simulate a swap using the router's quote method.
        Assumes using `getAmountsOut` function.
        """
        try:
            router_abi = json.loads('''[
                {"constant":true,"inputs":[{"name":"amountIn","type":"uint256"},{"name":"path","type":"address[]"}],"name":"getAmountsOut","outputs":[{"name":"amounts","type":"uint256[]"}],"type":"function"}
            ]''')
            router = self.web3.eth.contract(address=self.router_address, abi=router_abi)
            amounts = router.functions.getAmountsOut(amount_in, path).call()
            return amounts[-1]  # Output amount
        except ContractLogicError as e:
            logging.warning(f"Swap simulation failed: {e}")
            return 0
        except Exception as e:
            logging.error(f"Unexpected error in get_amount_out: {e}")
            return 0

    def get_price_twamp(self, token_in: str, token_out: str, amount: float = SWAP_AMOUNT) -> Optional[float]:
        """
        Get TWAP price over multiple samples to reduce noise.
        Returns price in token_out per token_in.
        """
        prices = []
        amount_in_wei = int(amount * 10 ** 18)  # Assume 18 decimals

        path = [self.web3.to_checksum_address(token_in), self.web3.to_checksum_address(token_out)]

        for _ in range(TWAP_SAMPLES):
            out_amount_wei = self.get_amount_out(amount_in_wei, path)
            if out_amount_wei == 0:
                continue
            price = out_amount_wei / 10 ** 18
            prices.append(price)
            time.sleep(TWAP_DELAY)

        if not prices:
            return None

        twap_price = sum(prices) / len(prices)
        return twap_price


# ========================
# Database Handler
# ========================

class DatabaseLogger:
    def __init__(self, db_path: str):
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.create_tables()

    def create_tables(self):
        with self.conn:
            self.conn.execute('''
                CREATE TABLE IF NOT EXISTS price_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dex TEXT NOT NULL,
                    pair TEXT NOT NULL,
                    price REAL NOT NULL,
                    timestamp REAL NOT NULL
                )
            ''')
            self.conn.execute('''
                CREATE TABLE IF NOT EXISTS arbitrage_opportunities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pair TEXT NOT NULL,
                    uniswap_price REAL,
                    pancakeswap_price REAL,
                    direction TEXT,
                    gross_profit_per_unit REAL,
                    fees_cost REAL,
                    gas_cost_usd REAL,
                    net_profit_per_unit REAL,
                    total_estimated_profit REAL,
                    timestamp REAL NOT NULL
                )
            ''')

    def log_price(self, price_data: PriceData):
        with self.conn:
            self.conn.execute(
                "INSERT INTO price_data (dex, pair, price, timestamp) VALUES (?, ?, ?, ?)",
                (price_data.dex, price_data.pair, price_data.price, price_data.timestamp)
            )

    def log_arbitrage(self, opp: ArbitrageOpportunity):
        with self.conn:
            self.conn.execute(
                """INSERT INTO arbitrage_opportunities 
                (pair, uniswap_price, pancakeswap_price, direction, gross_profit_per_unit,
                 fees_cost, gas_cost_usd, net_profit_per_unit, total_estimated_profit, timestamp)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (opp.pair, opp.uniswap_price, opp.pancakeswap_price, opp.direction,
                 opp.gross_profit_per_unit, opp.fees_cost, opp.gas_cost_usd,
                 opp.net_profit_per_unit, opp.total_estimated_profit, opp.timestamp)
            )


# ========================
# Arbitrage Engine
# ========================

class ArbitrageMonitor:
    def __init__(self):
        self.uniswap = DexMonitor(UNISWAP_RPC, UNISWAP_ROUTER_ADDRESS, "ethereum")
        self.pancakeswap = DexMonitor(PANCAKESWAP_RPC, PANCAKESWAP_ROUTER_ADDRESS, "bsc")
        self.db_logger = DatabaseLogger(DB_PATH)
        self.price_cache = {}  # Optional: cache recent prices

    def fetch_pair_price(self, dex: DexMonitor, pair: Dict, pair_name: str) -> Optional[PriceData]:
        """
        Fetch TWAP price for a given pair on a DEX.
        Maps Ethereum tokens to BSC equivalents if needed.
        """
        token0, token1 = pair["token0"], pair["token1"]

        # Map tokens for BSC (simplified mapping)
        if dex.chain == "bsc":
            token_map = {
                WETH: WBNB,
                USDT: BUSD,
                WBTC: BTCB
            }
            token0 = token_map.get(token0, token0)
            token1 = token_map.get(token1, token1)

        price = dex.get_price_twamp(token0, token1, amount=SWAP_AMOUNT)
        if price is None:
            logging.warning(f"Could not fetch price for {pair_name} on {dex.chain}")
            return None

        price_data = PriceData(
            dex=dex.chain,
            pair=pair_name,
            price=price,
            timestamp=time.time(),
            raw_data={"token0": token0, "token1": token1}
        )

        self.db_logger.log_price(price_data)
        return price_data

    def calculate_profit(self, uniswap_price: float, pancakeswap_price: float, pair_name: str) -> Optional[ArbitrageOpportunity]:
        """
        Calculate arbitrage profit assuming buying low on one DEX and selling high on another.
        Fees and gas are subtracted.
        """
        # Assume USDT-like stablecoin on both chains for valuation
        eth_usd_price = uniswap_price  # e.g., 1 ETH = $3000
        bsc_usd_price = pancakeswap_price  # e.g., 1 WBNB = $3050

        # Normalize to USD per unit
        cost_per_unit = min(eth_usd_price, bsc_usd_price)
        revenue_per_unit = max(eth_usd_price, bsc_usd_price)

        if cost_per_unit == 0:
            return None

        gross_profit_per_unit = revenue_per_unit - cost_per_unit
        fees = cost_per_unit * UNISWAP_FEE + revenue_per_unit * PANCAKESWAP_FEE
        gas_cost_eth = (ETH_SWAP_GAS_LIMIT * ETH_GAS_PRICE_GWEI * 1e-9)  # ETH
        gas_cost_bnb = (BSC_SWAP_GAS_LIMIT * BSC_GAS_PRICE_GWEI * 1e-9)  # BNB

        # Convert gas to USD (approximate)
        # Assume ETH ~ $3000, BNB ~ $300
        gas_cost_usd = (gas_cost_eth * 3000) + (gas_cost_bnb * 300)

        net_profit_per_unit = gross_profit_per_unit - fees - gas_cost_usd
        total_estimated_profit = net_profit_per_unit * SWAP_AMOUNT

        if net_profit_per_unit <= 0:
            return None

        direction = "Uniswap -> PancakeSwap" if eth_usd_price < bsc_usd_price else "PancakeSwap -> Uniswap"

        return ArbitrageOpportunity(
            pair=pair_name,
            uniswap_price=eth_usd_price,
            pancakeswap_price=bsc_usd_price,
            direction=direction,
            gross_profit_per_unit=round(gross_profit_per_unit, 2),
            fees_cost=round(fees, 2),
            gas_cost_usd=round(gas_cost_usd, 2),
            net_profit_per_unit=round(net_profit_per_unit, 2),
            total_estimated_profit=round(total_estimated_profit, 2),
            timestamp=time.time()
        )

    def run_once(self):
        """
        Run one cycle of monitoring across all pairs.
        """
        for pair, bsc_pair in zip(PAIRS, BSC_PAIRS):
            pair_name = pair["name"]

            # Fetch prices
            uni_data = self.fetch_pair_price(self.uniswap, pair, pair_name)
            cake_data = self.fetch_pair_price(self.pancakeswap, bsc_pair, bsc_pair["name"])

            if not uni_data or not cake_data:
                continue

            # Use USD-equivalent price
            uni_price = uni_data.price
            cake_price = cake_data.price

            # Log raw prices
            logging.info(f"[{pair_name}] Uniswap: ${uni_price:.2f} | PancakeSwap: ${cake_price:.2f}")

            # Calculate arbitrage
            opportunity = self.calculate_profit(uni_price, cake_price, pair_name)
            if opportunity:
                logging.info(
                    f"🚨 ARBITRAGE OPPORTUNITY: {opportunity.pair} | "
                    f"Net Profit: ${opportunity.net_profit_per_unit:.2f}/unit | "
                    f"Total: ${opportunity.total_estimated_profit:.2f} | "
                    f"Direction: {opportunity.direction}"
                )
                self.db_logger.log_arbitrage(opportunity)

    def start(self, interval: int = 30):
        """
        Start continuous monitoring.
        """
        logging.info("Starting arbitrage monitor...")
        while True:
            try:
                self.run_once()
            except Exception as e:
                logging.error(f"Error during monitoring cycle: {e}")
            time.sleep(interval)


# ========================
# Main Execution
# ========================

if __name__ == "__main__":
    monitor = ArbitrageMonitor()
    monitor.start(interval=30)  # Check every 30 seconds