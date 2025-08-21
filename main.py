import time
from web3 import Web3
from web3.types import TxReceipt
import json

# Configuration
RPC_URL = 'https://mainnet.infura.io/v3/YOUR_INFURA_PROJECT_ID'  # Replace with your RPC endpoint
PRIVATE_KEY = 'YOUR_PRIVATE_KEY'  # Replace with your wallet private key (for test_mode=False)
WALLET_ADDRESS = 'YOUR_WALLET_ADDRESS'  # Replace with your wallet address
TEST_MODE = True  # Set to False to enable automatic trading

# Token addresses
WETH = '0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2'
USDC = '0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48'

# Uniswap V4
UNISWAP_V4_QUOTER = '0x52F0E24D1c21C8A0cB1e5a5dD6198556BD9E1203'
UNISWAP_V4_POOL_MANAGER = '0x000000000004444c5dc75cB358380D2e3dE08A90'  # For reference, but swaps use Universal Router
UNISWAP_V4_UNIVERSAL_ROUTER = '0x66a9893cC07d91D95644aeDd05D03f95E1dbA8aF'
FEE = 3000  # 0.3%
TICK_SPACING = 60  # Standard for 0.3% fee pools
HOOKS = '0x0000000000000000000000000000000000000000'  # No hooks for basic pool

# PancakeSwap V3 on Ethereum
PANCAKE_V3_QUOTER = '0xb048BbC1EE6B733FFFcfb9E9CeF7375518e25997'
PANCAKE_V3_SWAP_ROUTER = '0x1b81D678ffb9C0263b24a97847620C99d213eB14'
PANCAKE_FEE = 3000  # 0.3%

# Threshold for arbitrage (adjust based on gas costs, e.g., 0.1% profit)
PROFIT_THRESHOLD = 1.001  # 0.1% profit after round trip

# ABI fragments
quoter_v4_abi = [
    {
        "name": "quoteExactInputSingle",
        "type": "function",
        "stateMutability": "nonpayable",
        "inputs": [
            {"name": "key", "type": "tuple", "components": [
                {"name": "currency0", "type": "address"},
                {"name": "currency1", "type": "address"},
                {"name": "fee", "type": "uint24"},
                {"name": "tickSpacing", "type": "int24"},
                {"name": "hooks", "type": "address"}
            ]},
            {"name": "zeroForOne", "type": "bool"},
            {"name": "exactAmount", "type": "uint256"},
            {"name": "hookData", "type": "bytes"}
        ],
        "outputs": [
            {"name": "amountOut", "type": "uint256"},
            {"name": "sqrtPriceX96After", "type": "uint160"},
            {"name": "tickAfter", "type": "int24"},
            {"name": "protocolFee", "type": "uint16"},
            {"name": "hookFee", "type": "uint256"}
        ]
    }
]

quoter_v3_abi = [
    {
        "inputs": [
            {"name": "tokenIn", "type": "address"},
            {"name": "tokenOut", "type": "address"},
            {"name": "fee", "type": "uint24"},
            {"name": "amountIn", "type": "uint256"},
            {"name": "sqrtPriceLimitX96", "type": "uint160"}
        ],
        "name": "quoteExactInputSingle",
        "outputs": [
            {"name": "amountOut", "type": "uint256"},
            {"name": "sqrtPriceX96After", "type": "uint160"},
            {"name": "initializedTicksCrossed", "type": "uint32"},
            {"name": "gasEstimate", "type": "uint256"}
        ],
        "stateMutability": "nonpayable",
        "type": "function"
    }
]

swap_router_v3_abi = [
    {
        "inputs": [
            {"components": [
                {"name": "tokenIn", "type": "address"},
                {"name": "tokenOut", "type": "address"},
                {"name": "fee", "type": "uint24"},
                {"name": "recipient", "type": "address"},
                {"name": "amountIn", "type": "uint256"},
                {"name": "amountOutMinimum", "type": "uint256"},
                {"name": "sqrtPriceLimitX96", "type": "uint160"}
            ], "name": "params", "type": "tuple"}
        ],
        "name": "exactInputSingle",
        "outputs": [{"name": "amountOut", "type": "uint256"}],
        "stateMutability": "payable",
        "type": "function"
    }
]

# Note: For Uniswap V4 swaps, we recommend using the uniswap-universal-router-decoder library for simplicity.
# Install with: pip install uniswap-universal-router-decoder
# Here, we provide quoting for both, and trading for PancakeSwap. For Uniswap V4 trading, use the library or implement Universal Router calls.

w3 = Web3(Web3.HTTPProvider(RPC_URL))

uniswap_quoter = w3.eth.contract(address=UNISWAP_V4_QUOTER, abi=quoter_v4_abi)
pancake_quoter = w3.eth.contract(address=PANCAKE_V3_QUOTER, abi=quoter_v3_abi)
pancake_router = w3.eth.contract(address=PANCAKE_V3_SWAP_ROUTER, abi=swap_router_v3_abi)

pool_key = (USDC, WETH, FEE, TICK_SPACING, HOOKS)

def get_quote_uniswap_v4(amount_in, zero_for_one):
    hook_data = b''
    quote = uniswap_quoter.functions.quoteExactInputSingle(pool_key, zero_for_one, amount_in, hook_data).call()
    return quote[0]  # amountOut

def get_quote_pancake_v3(token_in, token_out, amount_in):
    sqrt_price_limit = 0
    quote = pancake_quoter.functions.quoteExactInputSingle(token_in, token_out, PANCAKE_FEE, amount_in, sqrt_price_limit).call()
    return quote[0]  # amountOut

def execute_swap_pancake(token_in, token_out, amount_in, amount_out_min):
    if TEST_MODE:
        print("Test mode: Would execute swap on PancakeSwap")
        return None
    params = (token_in, token_out, PANCAKE_FEE, WALLET_ADDRESS, amount_in, amount_out_min, 0)
    tx = pancake_router.functions.exactInputSingle(params).build_transaction({
        'from': WALLET_ADDRESS,
        'value': 0,
        'gas': 200000,
        'gasPrice': w3.to_wei('5', 'gwei'),
        'nonce': w3.eth.get_transaction_count(WALLET_ADDRESS),
    })
    signed_tx = w3.eth.account.sign_transaction(tx, PRIVATE_KEY)
    tx_hash = w3.eth.send_raw_transaction(signed_tx.rawTransaction)
    receipt: TxReceipt = w3.eth.wait_for_transaction_receipt(tx_hash)
    return receipt

# For Uniswap V4 swap, use the following example with the library:
# from uniswap_universal_router_decoder import RouterDecoder  # Or the appropriate import
# But to keep self-contained, implement trading as exercise or use library.

def check_arbitrage():
    amount_weth = 10**18  # 1 WETH

    # Direction 1: Sell on Uniswap (WETH -> USDC), Buy on Pancake (USDC -> WETH)
    usdc_out_uni = get_quote_uniswap_v4(amount_weth, False)  # zeroForOne=False: WETH (1) to USDC (0)
    weth_out_pan = get_quote_pancake_v3(USDC, WETH, usdc_out_uni)
    profit1 = weth_out_pan / amount_weth
    if profit1 > PROFIT_THRESHOLD:
        print(f"Arbitrage opportunity: Uniswap -> Pancake | Profit factor: {profit1}")
        if not TEST_MODE:
            # Execute swaps sequentially (risky, use flashloan for production)
            # First swap on Uniswap V4 (implement using Universal Router)
            print("Executing swap on Uniswap V4... (implementation required)")
            # Then swap on Pancake
            execute_swap_pancake(USDC, WETH, usdc_out_uni, 0)  # Use better min out in practice

    # Direction 2: Sell on Pancake (WETH -> USDC), Buy on Uniswap (USDC -> WETH)
    usdc_out_pan = get_quote_pancake_v3(WETH, USDC, amount_weth)
    weth_out_uni = get_quote_uniswap_v4(usdc_out_pan, True)  # zeroForOne=True: USDC (0) to WETH (1)
    profit2 = weth_out_uni / amount_weth
    if profit2 > PROFIT_THRESHOLD:
        print(f"Arbitrage opportunity: Pancake -> Uniswap | Profit factor: {profit2}")
        if not TEST_MODE:
            # First swap on Pancake
            execute_swap_pancake(WETH, USDC, amount_weth, 0)
            # Then swap on Uniswap V4 (implement)
            print("Executing swap on Uniswap V4... (implementation required)")

# Main loop
while True:
    try:
        check_arbitrage()
    except Exception as e:
        print(f"Error: {e}")
    time.sleep(10)  # Check every 10 seconds