"""
FTS-ATLAS Webhook Server
=================================================
TradingView Webhook Receiver with ATLAS Recovery Engine

Features:
- Unified -25% stop loss
- ROI-based trailing stop system
- 60-second monitoring interval
- 5-minute mark trailing checks
- Dynamic precision handling
- Fast initial stop loss check (10s after entry)
- Automatic manual closure detection
"""

import os
import sys
import json
import logging
import threading
import time
import asyncio
import hmac
import hashlib
import aiohttp
from datetime import datetime, timedelta, timezone
from flask import Flask, request, jsonify
from binance.client import Client
from threading import Lock
from logging.handlers import RotatingFileHandler
from typing import Dict, Any, Optional, List, Tuple
from pathlib import Path

# ATLAS engine import
from atlas_engine import ATLASEngine

# ========================================
# Global Variables
# ========================================

ACTIVE_USERS = []

MONITOR_INTERVAL = 60  # seconds (1 minute)
MAX_POSITIONS = 3  # maximum concurrent positions

# VERSION removed

# Windows UTF-8 enforcement
if sys.platform.startswith('win'):
    os.environ['PYTHONIOENCODING'] = 'utf-8'
    import codecs

    if hasattr(sys.stdout, 'buffer'):
        sys.stdout = codecs.getwriter('utf-8')(sys.stdout.buffer, 'strict')
    if hasattr(sys.stderr, 'buffer'):
        sys.stderr = codecs.getwriter('utf-8')(sys.stderr.buffer, 'strict')

# ========================================
# Logging Setup
# ========================================
if not os.path.exists('logs'):
    os.makedirs('logs')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        RotatingFileHandler(
            'logs/webhook_server.log',
            maxBytes=10 * 1024 * 1024,  # 10MB
            backupCount=5,
            encoding='utf-8'
        )
    ]
)

# Flask app
app = Flask(__name__)
logger = logging.getLogger(__name__)

# Binance clients and user configs
clients = {}
user_configs = {}

# ATLAS engine instance
atlas = None

# Background thread reference
monitor_thread = None


# ========================================
# 🆕 A++ Strategy Helper Functions
# ========================================

def is_5min_mark() -> bool:
    """
    Check if current time is at 5-minute mark (0, 5, 10, 15, 20, 25...)

    Returns:
        True if current minute is divisible by 5, False otherwise
    """
    current_minute = datetime.now().minute
    return current_minute % 5 == 0


def should_skip_first_trailing_check(entry_timestamp: Optional[float]) -> bool:
    """
    Check if we should skip trailing check due to 60-second protection period

    Args:
        entry_timestamp: Unix timestamp of position entry (seconds)

    Returns:
        True if within 60 seconds of entry, False otherwise
    """
    if entry_timestamp is None:
        return False

    current_time = time.time()
    elapsed_seconds = current_time - entry_timestamp

    return elapsed_seconds < 60


# ========================================
# Dynamic Precision Management System
# ========================================

PRECISION_CACHE = {}  # quantity precision
PRICE_PRECISION_CACHE = {}  # price precision
DEFAULT_PRECISION = 4


def initialize_precision_cache(client: Client):
    """
    Query and cache precision info for all symbols from Binance API

    - pricePrecision: decimal places for price
    - LOT_SIZE minQty: decimal places for quantity
    """
    global PRECISION_CACHE, PRICE_PRECISION_CACHE

    try:
        exchange_info = client.futures_exchange_info()
        symbols_processed = 0

        for symbol_info in exchange_info['symbols']:
            symbol = symbol_info['symbol']

            # Price precision
            price_precision = symbol_info.get('pricePrecision', DEFAULT_PRECISION)
            PRICE_PRECISION_CACHE[symbol] = price_precision

            # Quantity precision (LOT_SIZE)
            for filter_item in symbol_info['filters']:
                if filter_item['filterType'] == 'LOT_SIZE':
                    min_qty = float(filter_item['minQty'])

                    qty_str = f"{min_qty:.10f}".rstrip('0')
                    if '.' in qty_str:
                        precision = len(qty_str.split('.')[1])
                    else:
                        precision = 0

                    PRECISION_CACHE[symbol] = precision
                    break

            symbols_processed += 1

        logger.info(f"✅ Precision cache initialized: {symbols_processed} symbols")

    except Exception as e:
        logger.error(f"Precision cache init failed: {e}")
        logger.warning("Using default precision")


def get_price_precision(symbol: str, current_price: float = None) -> int:
    """
    Get decimal places for symbol price

    Priority:
    1. Cached API precision
    2. Price-based calculation (fallback)
    3. Default value (4 decimals)

    Args:
        symbol: Ticker symbol (e.g. 'BTCUSDT')
        current_price: Current price (for fallback)

    Returns:
        Decimal places (0-8)
    """
    if symbol in PRICE_PRECISION_CACHE:
        return PRICE_PRECISION_CACHE[symbol]

    if current_price and current_price > 0:
        if current_price < 0.00001:
            return 8
        elif current_price < 0.0001:
            return 7
        elif current_price < 0.001:
            return 6
        elif current_price < 0.01:
            return 5
        elif current_price < 0.1:
            return 4
        elif current_price < 1:
            return 3
        elif current_price < 100:
            return 2
        else:
            return 0

    return DEFAULT_PRECISION


def format_dynamic_price(price: float, symbol: str = None, client=None) -> str:
    """
    Dynamically format price

    - Micro coins: 0.00885213 (show precisely)
    - Regular coins: 67,234.50 (thousands separator)

    Args:
        price: Price value
        symbol: Symbol (for precision lookup)
        client: Binance client (for precision lookup)

    Returns:
        Formatted price string
    """
    if atlas and hasattr(atlas, 'precision_manager'):
        return atlas.precision_manager.format_price(price, symbol, client)

    if price == 0:
        return "0"

    if symbol:
        precision = get_price_precision(symbol, price)
    else:
        precision = get_price_precision(None, price)

    if price < 0.001:
        return f"{price:.{precision}f}"
    elif price < 1:
        return f"{price:.{max(4, precision)}f}"
    elif price < 100:
        return f"{price:.{min(2, precision)}f}"
    else:
        return f"{price:,.0f}"


def get_dynamic_precision(symbol: str, client=None, current_price: float = None) -> int:
    """
    Get dynamic decimal places for symbol (atlas_engine compatible)

    Args:
        symbol: Ticker symbol
        client: Binance client
        current_price: Current price

    Returns:
        Decimal places
    """
    if atlas and hasattr(atlas, 'precision_manager'):
        return atlas.precision_manager.get_precision(symbol, client, current_price)

    return get_price_precision(symbol, current_price)


# ========================================
# Config Loading
# ========================================

def load_config():
    """Load config file (supports both formats)"""
    global clients, user_configs, atlas, ACTIVE_USERS

    config_file = 'config/user_config.json'

    os.makedirs('config', exist_ok=True)

    if not os.path.exists(config_file):
        default_config = {
            "users": [
                {
                    "user_id": "user1",
                    "api_key": "YOUR_BINANCE_API_KEY",
                    "api_secret": "YOUR_BINANCE_API_SECRET",
                    "enabled": True,
                    "leverage": 10,
                    "margin_mode": "isolated"
                }
            ]
        }

        with open(config_file, 'w', encoding='utf-8') as f:
            json.dump(default_config, f, indent=4, ensure_ascii=False)

        logger.warning("✋ config/user_config.json created. Please configure API keys.")
        sys.exit(1)

    with open(config_file, 'r', encoding='utf-8') as f:
        config = json.load(f)

    # Auto-detect format
    if isinstance(config, list):
        logger.info("📝 Config format: Array (legacy)")
        users_list = config
    elif isinstance(config, dict) and 'users' in config:
        logger.info("📝 Config format: Object wrapper (modern)")
        users_list = config.get('users', [])
    else:
        logger.error("❌ Invalid config format")
        sys.exit(1)

    ACTIVE_USERS = []

    # API key validation and client creation
    for user_cfg in users_list:
        user_id = user_cfg['user_id']
        api_key = user_cfg['api_key']
        api_secret = user_cfg['api_secret']
        enabled = user_cfg.get('enabled', True)

        # Check for template
        if 'YOUR_BINANCE' in api_key or 'YOUR_BINANCE' in api_secret:
            logger.error(f"❌ {user_id}: API keys not configured (template state)")
            continue

        if not enabled:
            logger.info(f"⏸️ {user_id}: Disabled")
            continue

        try:
            client = Client(api_key, api_secret, testnet=False)
            account = client.futures_account()

            if account:
                balance = float(account.get('totalWalletBalance', 0))
                clients[user_id] = client
                user_configs[user_id] = user_cfg
                ACTIVE_USERS.append(user_id)
                logger.info(f"✅ {user_id}: API connected (balance: {balance:.2f} USDT)")
            else:
                logger.error(f"❌ {user_id}: API connection failed (no response)")

        except Exception as e:
            error_msg = str(e)
            if 'Invalid API-key' in error_msg:
                logger.error(f"❌ {user_id}: Invalid API key")
            elif 'Signature for this request is not valid' in error_msg:
                logger.error(f"❌ {user_id}: Invalid API Secret")
            else:
                logger.error(f"❌ {user_id}: API error - {error_msg}")

    if not clients:
        logger.error("❌ No active users. Check user_config.json.")
        sys.exit(1)

    logger.info(f"📊 Total {len(clients)} users activated")

    # Initialize ATLAS engine
    atlas = ATLASEngine(data_dir='data')
    logger.info("🔥 ATLAS Engine initialized")

    # Initialize precision cache
    first_client = list(clients.values())[0]
    initialize_precision_cache(first_client)


def get_all_active_users():
    """Return list of active users"""
    return ACTIVE_USERS


# ========================================
# Flexible Webhook Parsing
# ========================================

def parse_webhook_data(data: dict) -> Tuple[Optional[str], Optional[str], str]:
    """
    Flexible webhook data parsing

    Supported formats:
    1. symbol/ticker field names
    2. side/direction/action field names
    3. {{ticker}} template (TradingView)
    4. BINANCE:BTCUSDT exchange prefix
    5. buy/sell → long/short auto-conversion

    Returns:
        (symbol, direction, error_message)
    """

    # 1. Parse symbol
    raw_symbol = data.get('symbol') or data.get('ticker') or ''

    if not raw_symbol:
        return (None, None, "No symbol info (need symbol or ticker field)")

    # Detect unsubstituted {{ticker}}
    if '{{' in raw_symbol or '}}' in raw_symbol:
        return (None, None, f"TradingView template not substituted: {raw_symbol}")

    # Remove exchange prefix
    if ':' in raw_symbol:
        raw_symbol = raw_symbol.split(':')[-1]
        logger.info(f"[Parse] Removed exchange prefix: {data.get('symbol')} → {raw_symbol}")

    # Normalize
    symbol = raw_symbol.replace('/', '').replace(' ', '').strip().upper()

    # Remove suffixes not used in Binance futures
    if '.' in symbol:
        original_symbol = symbol
        symbol = symbol.split('.')[0]  # Remove .P, .PERP, etc.
        logger.info(f"[Parse] Removed suffix: {original_symbol} → {symbol}")

    # Remove hyphen suffix (e.g. BTCUSDT-PERP → BTCUSDT)
    if '-' in symbol:
        original_symbol = symbol
        symbol = symbol.split('-')[0]
        logger.info(f"[Parse] Removed hyphen suffix: {original_symbol} → {symbol}")

    if not symbol:
        return (None, None, "Symbol is empty")

    logger.info(f"[Parse] Final symbol: {raw_symbol} → {symbol}")

    # 2. Parse direction
    raw_direction = (
            data.get('side') or
            data.get('direction') or
            data.get('action') or
            ''
    ).strip().lower()

    if not raw_direction:
        return (symbol, None, "No direction info (need side, direction, or action field)")

    # Normalize direction
    direction_map = {
        'long': 'LONG',
        'buy': 'LONG',
        'short': 'SHORT',
        'sell': 'SHORT'
    }

    direction = direction_map.get(raw_direction)

    if not direction:
        return (symbol, None, f"Invalid direction: {raw_direction}")

    if raw_direction in ['buy', 'sell']:
        logger.info(f"[Parse] Direction conversion: {raw_direction} → {direction}")
    else:
        logger.info(f"[Parse] Direction: {raw_direction} → {direction}")

    return (symbol, direction, '')


def validate_webhook_payload(data: dict) -> Tuple[bool, str]:
    """Validate webhook payload"""
    if not data:
        return (False, "Webhook data is empty")

    if 'user_id' not in data:
        return (False, "user_id field missing")

    leverage = data.get('leverage', 10)
    if not isinstance(leverage, (int, float)) or leverage < 1 or leverage > 125:
        return (False, f"Invalid leverage: {leverage}")

    return (True, '')


# ========================================
# Binance API Functions
# ========================================

def check_api_weight(client: Client) -> int:
    """Check API weight"""
    try:
        info = client.futures_exchange_info()
        return 0
    except Exception as e:
        logger.error(f"API weight check failed: {e}")
        return 0


def get_usdt_balance(client: Client) -> Optional[float]:
    """Query USDT balance"""
    try:
        account = client.futures_account()
        for asset in account.get('assets', []):
            if asset['asset'] == 'USDT':
                wallet_balance = float(asset['walletBalance'])
                logger.info(f"💰 USDT balance: {wallet_balance:.2f}")
                return wallet_balance

        logger.warning("USDT balance not found")
        return None
    except Exception as e:
        logger.error(f"Balance query failed: {e}")
        return None


def get_current_position(client: Client, symbol: str) -> tuple:
    """Query current position info"""
    try:
        positions = client.futures_position_information(symbol=symbol)

        for pos in positions:
            quantity = float(pos['positionAmt'])

            if quantity != 0:
                side = 'long' if quantity > 0 else 'short'
                entry_price = float(pos['entryPrice'])
                unrealized_pnl = float(pos['unRealizedProfit'])

                formatted_entry = format_dynamic_price(entry_price, symbol, client)
                formatted_pnl = f"{unrealized_pnl:+.2f}"

                logger.info(
                    f"📊 Position: {symbol} {side.upper()} | Quantity: {abs(quantity)} | Entry: {formatted_entry} | Unrealized PNL: ${formatted_pnl}")

                if atlas and hasattr(atlas, 'precision_manager'):
                    atlas.precision_manager.update_from_api_response(symbol, pos['entryPrice'])

                return (side, abs(quantity), entry_price, unrealized_pnl)

        return ('none', 0, 0, 0)

    except Exception as e:
        logger.error(f"Position query failed ({symbol}): {e}")
        return ('none', 0, 0, 0)


def calculate_roi(entry_price: float, current_price: float,
                  position_type: str, leverage: int = 10) -> float:
    """
    Calculate accurate ROI (with leverage)

    Args:
        entry_price: Entry price
        current_price: Current price
        position_type: 'long' or 'short'
        leverage: Leverage multiplier

    Returns:
        ROI (%)
    """
    if entry_price == 0:
        return 0.0

    if position_type.lower() == 'long':
        roi = ((current_price - entry_price) / entry_price) * leverage * 100
    else:
        roi = ((entry_price - current_price) / entry_price) * leverage * 100

    return roi


def close_position(client: Client, symbol: str, position_type: str,
                   user_id: str = None, reason: str = '') -> Tuple[bool, Optional[float]]:
    """
    Close position (returns actual PNL)

    Returns:
        (success: bool, actual_pnl: float or None)
    """
    try:
        positions = client.futures_position_information(symbol=symbol)

        pos_amt = 0
        entry_price = 0
        unrealized_pnl = None

        for pos in positions:
            quantity = float(pos['positionAmt'])
            if quantity != 0:
                pos_amt = quantity
                entry_price = float(pos['entryPrice'])
                unrealized_pnl = float(pos['unRealizedProfit'])
                break

        if pos_amt == 0:
            logger.warning(f"No position to close: {symbol}")
            return (False, None)

        # Market order to close
        order_side = 'SELL' if pos_amt > 0 else 'BUY'

        order = client.futures_create_order(
            symbol=symbol,
            side=order_side,
            type='MARKET',
            quantity=abs(pos_amt),
            reduceOnly=True
        )

        logger.info(f"✅ Closed: {symbol} | Reason: {reason}")
        logger.info(f"   Order ID: {order['orderId']}")

        time.sleep(0.5)

        if unrealized_pnl is not None:
            logger.info(f"   💰 Closure PNL: ${unrealized_pnl:.2f} (unRealizedProfit)")
            return (True, unrealized_pnl)
        else:
            try:
                for _ in range(3):
                    time.sleep(0.5)
                    positions = client.futures_position_information(symbol=symbol)
                    for pos in positions:
                        if float(pos['positionAmt']) == 0:
                            realized = float(pos.get('realizedPnl', 0))
                            if realized != 0:
                                logger.info(f"   💰 Closure PNL: ${realized:.2f} (realizedPnl)")
                                return (True, realized)
            except:
                pass

            logger.warning(f"   ⚠️ PNL query failed - returning None")
            return (True, None)

    except Exception as e:
        logger.error(f"Close failed ({symbol}): {e}")
        return (False, None)


def enter_position(client, symbol: str, side: str, margin: float, leverage: int = 10):
    """
    Market entry (maintains base logic)
    """
    try:
        # Set leverage
        try:
            client.futures_change_leverage(symbol=symbol, leverage=leverage)
            logger.info(f"[Leverage] {symbol} {leverage}x set")
        except Exception as e:
            logger.warning(f"[Leverage] {symbol} set failed: {e}")

        # Exchange info
        ex = client.futures_exchange_info()
        sym_info = next((s for s in ex.get('symbols', []) if s.get('symbol') == symbol), None)
        if not sym_info:
            logger.error(f"[Symbol] Trading info not found: {symbol}")
            return (False, 0, 0)

        price_precision = int(sym_info.get('pricePrecision', 2))
        qty_precision = int(sym_info.get('quantityPrecision', 0))

        # Safe LOT_SIZE minQty query
        min_qty = None
        for f in sym_info.get('filters', []):
            if f.get('filterType') == 'LOT_SIZE':
                try:
                    min_qty = float(f.get('minQty', 0))
                except Exception:
                    min_qty = 0.0
                break
        if min_qty is None:
            logger.error(f"[Symbol] LOT_SIZE filter not found: {symbol}")
            return (False, 0, 0)

        # Current price
        try:
            ticker = client.futures_symbol_ticker(symbol=symbol)
            last_price = float(ticker.get('price'))
        except Exception:
            mp = client.futures_mark_price(symbol=symbol)
            last_price = float(mp.get('markPrice'))

        # Notional = margin × leverage
        notional = float(margin) * float(leverage)
        logger.info(f"[Calc] Margin: ${margin:.2f} × {leverage}x = ${notional:.2f} (notional)")

        # Quantity = notional / price
        raw_qty = notional / last_price if last_price > 0 else 0.0

        # Apply precision
        if qty_precision > 0:
            qty = float(f"{raw_qty:.{qty_precision}f}")
        else:
            qty = int(raw_qty)

        # Check minimum quantity
        if qty < min_qty:
            logger.error(f"Insufficient quantity: {qty} < minimum {min_qty}")
            return (False, 0, 0)

        # Order side
        order_side = "BUY" if side.upper() == "LONG" else "SELL"

        # Market order
        client.futures_create_order(
            symbol=symbol,
            side=order_side,
            type="MARKET",
            quantity=qty
        )

        display_price = f"{last_price:,.{price_precision}f}" if price_precision > 0 else f"{last_price:,.0f}"
        logger.info(f"[Order] {symbol} {side.upper()} | Quantity: {qty} | Expected price: {display_price}")
        return (True, qty, last_price)

    except Exception as e:
        logger.exception(f"[enter_position] Error: {e}")
        return (False, 0, 0)


# ========================================
# Trailing Stop Sync
# ========================================

def sync_trailing_stops():
    """Restore trailing stops on server restart"""
    global atlas, clients

    logger.info("🔄 Trailing stop sync started...")

    backup_file = f"data/trailing_stops_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    if os.path.exists('data/trailing_stops.json'):
        import shutil
        shutil.copy('data/trailing_stops.json', backup_file)
        logger.info(f"📦 Trailing stops backup: {backup_file}")

    # Query actual positions
    active_positions = {}
    logger.info("📊 Querying actual positions...")

    for user_id, client in clients.items():
        try:
            positions = client.futures_account()['positions']
            user_positions = []

            for pos in positions:
                if float(pos['positionAmt']) != 0:
                    symbol = pos['symbol']
                    side = 'long' if float(pos['positionAmt']) > 0 else 'short'
                    entry_price = float(pos['entryPrice'])
                    leverage = int(pos.get('leverage', 10))

                    key = f"{user_id}_{symbol}"
                    active_positions[key] = {
                        'symbol': symbol,
                        'side': side,
                        'entry_price': entry_price,
                        'leverage': leverage
                    }
                    user_positions.append(symbol)

            if user_positions:
                logger.info(f"   ✅ {user_id}: {len(user_positions)} positions")
                for sym in user_positions:
                    logger.info(f"      - {sym}")

        except Exception as e:
            logger.error(f"   ❌ {user_id} position query failed: {e}")

    # Validate trailing stops
    logger.info(f"\n🔍 Validating trailing stops...")

    # Clean old structure data
    for key in list(atlas.trailing_stops.keys()):
        if '_' in key and key not in active_positions:
            logger.warning(f"   🗑️ {key}: Old data structure or no position - removed")
            del atlas.trailing_stops[key]
            continue

    # Compare with actual positions
    old_removed = 0
    reinitialized = 0

    for key, pos_data in active_positions.items():
        user_id, ticker = key.split('_', 1)
        existing = atlas.trailing_stops.get(key)

        # Check entry price mismatch
        if existing:
            if abs(existing['entry_price'] - pos_data['entry_price']) > 0.01:
                existing_formatted = format_dynamic_price(existing['entry_price'], ticker, clients.get(user_id))
                actual_formatted = format_dynamic_price(pos_data['entry_price'], ticker, clients.get(user_id))

                logger.warning(f"   ⚠️ {user_id} {ticker}: Entry price mismatch")
                logger.warning(f"      File: {existing_formatted} vs Actual: {actual_formatted}")

                # Reinitialize
                cumulative_loss = atlas.get_cumulative_loss(user_id, ticker)
                tier = atlas.determine_tier(user_id, cumulative_loss)
                tier_config = atlas.TIER_CONFIG[tier]

                atlas.init_trailing_stop(
                    user_id,
                    ticker,
                    pos_data['entry_price'],
                    pos_data['side'],
                    tier_config
                )

                reinitialized += 1
                entry_formatted = format_dynamic_price(pos_data['entry_price'], ticker, clients.get(user_id))
                logger.info(f"   ✅ {user_id} {ticker}: Reset complete")
                logger.info(f"      Entry: {entry_formatted} | Tier: {tier} | Leverage: {pos_data['leverage']}x")

            # Check direction mismatch
            elif existing['direction'] != pos_data['side']:
                logger.warning(f"   ⚠️ {user_id} {ticker}: Direction mismatch - removed")
                del atlas.trailing_stops[key]
                old_removed += 1

    # Complete old structure cleanup
    if old_removed > 0:
        logger.info(f"   📦 Old data cleanup: {old_removed} items")

    # Sync completion report
    logger.info(f"\n{'=' * 60}")
    logger.info(f"✅ Trailing stop sync complete")
    logger.info(f"   Validated: {len(atlas.trailing_stops)} items")
    logger.info(f"   Reset: {reinitialized} items")
    logger.info(f"   Removed: {old_removed} items")
    logger.info(f"{'=' * 60}\n")


def safe_get_mark_price(client, symbol: str, fallback: float | None = None) -> float | None:
    """
    Safe mark price query with priority:
    1) futures_mark_price(symbol=...)
    2) futures_symbol_ticker(symbol=...)
    3) fallback (usually entryPrice)
    Returns None on failure
    """
    try:
        mp = client.futures_mark_price(symbol=symbol)
        price_str = mp.get("markPrice")
        if price_str is not None:
            return float(price_str)
    except Exception:
        pass

    try:
        tk = client.futures_symbol_ticker(symbol=symbol)
        price_str = tk.get("price")
        if price_str is not None:
            return float(price_str)
    except Exception:
        pass

    return fallback


# ========================================
# 🆕 v4.4.0: 개선된 가격 조회 및 빠른 체크
# ========================================

def get_price_with_retry(client, symbol: str, max_retries: int = 3) -> Optional[float]:
    """
    강력한 가격 조회 (재시도 포함)

    1차: futures_mark_price()
    2차: futures_symbol_ticker()
    3차: None 반환

    Args:
        client: Binance client
        symbol: Symbol name
        max_retries: Maximum retry attempts

    Returns:
        Price or None
    """
    for attempt in range(max_retries):
        try:
            mp = client.futures_mark_price(symbol=symbol)
            price = float(mp['markPrice'])
            if price > 0:
                logger.debug(f"[PriceRetry] {symbol} Mark price 성공 (시도 {attempt+1}/{max_retries}): {price}")
                return price
        except Exception as e:
            logger.debug(f"[PriceRetry] {symbol} Mark price 시도 {attempt+1}/{max_retries} 실패: {e}")

            try:
                tk = client.futures_symbol_ticker(symbol=symbol)
                price = float(tk['price'])
                if price > 0:
                    logger.debug(f"[PriceRetry] {symbol} Symbol ticker 성공 (시도 {attempt+1}/{max_retries}): {price}")
                    return price
            except Exception as e2:
                logger.debug(f"[PriceRetry] {symbol} Symbol ticker 시도 {attempt+1}/{max_retries} 실패: {e2}")

        if attempt < max_retries - 1:
            time.sleep(0.5)  # 0.5초 대기 후 재시도

    logger.error(f"❌ [PriceRetry] {symbol} 모든 시도 실패 ({max_retries}회)")
    return None


async def initial_stoploss_check(user_id: str, symbol: str, client, delay: int = 10):
    """
    🆕 v4.4.0: 진입 후 빠른 초기 손절 체크

    웹훅 진입 후 10초만에 첫 손절 체크 실행
    급락 시 빠른 대응 가능

    Args:
        user_id: User ID
        symbol: Symbol name
        client: Binance client
        delay: Delay in seconds before check (default 10)
    """
    await asyncio.sleep(delay)

    try:
        logger.info(f"⚡ [빠른체크] {user_id} {symbol} 진입 후 {delay}초 경과, 손절 체크 시작")

        # 포지션 확인
        positions = client.futures_position_information(symbol=symbol)

        for pos in positions:
            amt = float(pos.get('positionAmt', 0))
            if amt == 0:
                continue

            entry = float(pos['entryPrice'])

            # Mark price 재시도 조회
            mark = get_price_with_retry(client, symbol, max_retries=3)

            if not mark or mark <= 0:
                logger.warning(f"⚡ [빠른체크] {symbol} 가격 조회 실패, 체크 중단")
                return

            # ROI 계산
            direction = 'long' if amt > 0 else 'short'
            leverage = int(pos.get('leverage', 10))
            roi = calculate_roi(entry, mark, direction, leverage)

            # ✅ ROI 검증
            if abs(roi) > 1000:
                logger.error(f"❌ [빠른체크] {symbol} 비정상 ROI: {roi:.2f}% (entry={entry}, mark={mark})")
                return

            # 손절 체크
            stop_loss = -25.0

            logger.info(f"⚡ [빠른체크] {symbol} {direction.upper()} | ROI: {roi:+.2f}% | 손절선: {stop_loss:.2f}%")

            if roi <= stop_loss:
                logger.warning(f"💀 [빠른손절발동] {symbol} ROI {roi:.2f}% <= {stop_loss:.2f}%")

                # 가격 포맷팅
                entry_fmt = format_dynamic_price(entry, symbol, client)
                mark_fmt = format_dynamic_price(mark, symbol, client)

                logger.warning(f"   진입가: {entry_fmt} | 현재가: {mark_fmt}")

                # 청산 실행
                close_success, close_pnl = close_position(
                    client, symbol, direction,
                    user_id=user_id, reason="fast_stop_loss"
                )

                if close_success:
                    # PNL 기록
                    final_pnl = close_pnl if close_pnl is not None else (roi / leverage / 100) * entry * abs(amt)
                    atlas.record_close(user_id, symbol, final_pnl, use_unrealized_pnl=True)

                    # 트레일링 제거
                    atlas.remove_trailing_stop(user_id, symbol)

                    logger.info(f"✅ [빠른손절완료] {symbol} | PNL: {final_pnl:+.2f} USDT")
                else:
                    logger.error(f"❌ [빠른손절실패] {symbol}")
            else:
                logger.info(f"⚡ [빠른체크] {symbol} 손절 조건 미충족 (정상)")

    except Exception as e:
        logger.exception(f"❌ [빠른체크오류] {user_id} {symbol}: {e}")


# ========================================
# Position Monitoring (Complete Version)
# ========================================

async def monitor_positions():
    """
    Integrated monitoring
    - Repeats at MONITOR_INTERVAL
    - Daily reset + position monitor + trailing check + closure handling
    """
    global clients, atlas, MAX_POSITIONS

    interval = MONITOR_INTERVAL if 'MONITOR_INTERVAL' in globals() else 60
    max_pos = MAX_POSITIONS if 'MAX_POSITIONS' in globals() else 3

    logger.info("🎯 Position monitoring started")
    logger.info(f"   Monitor interval: {interval}s")
    logger.info(f"   Max positions: {max_pos}")
    logger.info(f"   Active users: {len(clients)}")

    last_reset_date = None

    while True:
        try:
            # (1) Daily reset
            now_kst = datetime.now(timezone(timedelta(hours=9)))
            current_date = now_kst.date()
            if last_reset_date != current_date:
                logger.info("\n" + "=" * 70)
                logger.info(f"🌅 Daily reset: {current_date}")
                for user_id, client in clients.items():
                    try:
                        balance = get_usdt_balance(client)
                        if balance and balance > 0:
                            atlas.initialize_daily_position(user_id, balance, max_positions=MAX_POSITIONS)
                            logger.info(f"✅ {user_id}: Daily amount initialized (balance: {balance:.2f} USDT)")
                    except Exception as e:
                        logger.error(f"❌ {user_id}: Daily init failed - {e}")
                last_reset_date = current_date
                logger.info("=" * 70)

            # (2) Wait (interval)
            await asyncio.sleep(interval)

            # (3) Position monitoring
            users = list(clients.keys())
            total_checked = 0

            for uid in users:
                client = clients.get(uid)
                if not client:
                    continue

                user_leverage = user_configs.get(uid, {}).get('leverage', 10)

                try:
                    acct = client.futures_account()
                    positions = acct.get('positions', [])

                    for pos in positions:
                        # Skip empty positions
                        amt = float(pos.get('positionAmt', 0))
                        if amt == 0:
                            continue

                        total_checked += 1
                        symbol = pos.get('symbol')
                        entry = float(pos.get('entryPrice', 0.0))
                        if entry == 0.0:
                            logger.warning(f"[{uid}] {symbol} no entryPrice - skip")
                            continue

                        # Safe mark price query
                        mark = pos.get('markPrice')
                        try:
                            mark = float(mark) if mark is not None else None
                        except Exception:
                            mark = None

                        if mark is None or mark == 0.0:
                            mark = safe_get_mark_price(client, symbol, fallback=entry)

                        # Direction/PNL
                        direction = 'long' if amt > 0 else 'short'
                        unrealized = float(pos.get('unRealizedProfit', 0))

                        # Leverage: position leverage priority
                        lev = int(pos.get('leverage', user_leverage))

                        # ✅ v4.4.0: ROI 계산 with 재시도 로직
                        if entry and mark:
                            roi = calculate_roi(entry, mark, direction, lev)
                        else:
                            logger.warning(
                                f"⚠️ {uid} {symbol} 가격 부족 (entry={entry}, mark={mark}) - 재시도 시도")

                            # 🆕 Mark price 재시도
                            mark = get_price_with_retry(client, symbol, max_retries=3)

                            if mark and entry:
                                logger.info(f"✅ {uid} {symbol} 가격 재시도 성공: {mark}")
                                roi = calculate_roi(entry, mark, direction, lev)
                            else:
                                logger.error(f"❌ {uid} {symbol} 가격 조회 완전 실패 - 포지션 스킵")
                                continue

                        # ✅ v4.4.0: ROI 검증 (비정상 값 차단)
                        if abs(roi) > 1000:
                            logger.error(f"❌ {uid} {symbol} 비정상 ROI: {roi:.2f}%")
                            logger.error(f"   entry={entry}, mark={mark}, lev={lev}, direction={direction}")
                            continue

                        # Cumulative loss / Tier
                        cumulative_loss = atlas.get_cumulative_loss(uid, symbol)
                        tier = atlas.determine_tier(uid, cumulative_loss)
                        tier_conf = atlas.TIER_CONFIG[tier]

                        if tier == 'TIER_5':
                            logger.critical(f"🚨 [TIER_5] {uid} {symbol} trading halted!")
                            logger.critical(
                                f"   Cumulative loss: {cumulative_loss:.2f} USDT "
                                f"({cumulative_loss / atlas.get_daily_position_size(uid) * 100:.1f}%)"
                            )
                            logger.critical("   Action: Manual closure or wait for daily reset")
                            continue

                        # Dynamic formatting
                        entry_fmt = format_dynamic_price(entry, symbol, client)
                        mark_fmt = format_dynamic_price(mark, symbol, client)

                        logger.info("\n" + "─" * 70)
                        logger.info(f"🔍 [{uid}] {symbol} {direction.upper()} | {tier}")
                        logger.info(f"   💵 Entry: {entry_fmt} | Current: {mark_fmt} | Leverage: {lev}x")
                        logger.info(f"   📊 ROI: {roi:+.2f}% | PNL: {unrealized:+.2f} USDT")
                        logger.info(
                            f"   🎯 Target: {tier_conf['target_profit']:.1f}% | Stop loss: {tier_conf['stop_loss']:.1f}%")
                        logger.info(f"   💰 Cumulative loss: {cumulative_loss:.2f} USDT")

                        # ==================== Closure checks start ====================

                        # ✅ v4.4.0: daily_amount 검증
                        daily_amount = atlas.get_daily_amount(uid)
                        if daily_amount <= 0:
                            logger.critical(f"🚨 {uid} daily_amount = {daily_amount} - 거래 불가")
                            continue

                        # 1️⃣ Stop loss check (runs every interval)
                        stop_loss_threshold = -abs(tier_conf['stop_loss'])

                        # ✅ v4.4.0: 손절 체크 상세 로깅
                        logger.info(f"🔍 [손절체크] {uid} {symbol}")
                        logger.info(f"   ROI: {roi:.2f}% | 손절선: {stop_loss_threshold:.2f}%")
                        logger.info(f"   Tier: {tier} | tier_conf stop_loss: {tier_conf['stop_loss']:.1f}%")
                        logger.info(f"   조건: {roi:.2f} <= {stop_loss_threshold:.2f} = {roi <= stop_loss_threshold}")

                        if roi <= stop_loss_threshold:
                            logger.warning(f"💀 [손절발동!] {uid} {symbol} ({direction.upper()})")
                            logger.warning(f"   현재 ROI: {roi:+.2f}% | 손절선: {stop_loss_threshold:+.2f}%")
                            logger.warning(f"   진입가: {entry_fmt} | 현재가: {mark_fmt}")
                            logger.warning(f"   예상 손실: {unrealized:.2f} USDT")

                            # Execute closure
                            try:
                                close_success, close_pnl = close_position(
                                    client, symbol, direction,
                                    user_id=uid, reason="stop_loss"
                                )

                                if close_success:
                                    final_pnl = close_pnl if close_pnl is not None else unrealized
                                    atlas.record_close(uid, symbol, final_pnl, use_unrealized_pnl=True)
                                    atlas.remove_trailing_stop(uid, symbol)
                                    logger.info(f"✅ [손절완료] {uid} {symbol} | PNL: {final_pnl:+.2f} USDT")
                                else:
                                    logger.error(f"❌ [손절실패] {uid} {symbol}")
                            except Exception as e:
                                logger.exception(f"❌ [손절예외] {uid} {symbol}: {e}")

                            continue
                        else:
                            logger.info(f"   ➡️ 손절 조건 미충족 (계속 보유)")


                        # 2️⃣ Trailing stop check (only at 5-minute marks + 60-second protection)
                        trail_data = atlas.trailing_stops.get(uid, {}).get(symbol)

                        # 🔥 A++ Strategy: Check 5-minute mark
                        if not is_5min_mark():
                            # Not at 5-minute mark - skip trailing check
                            logger.debug(f"   ⏭️ Not at 5-minute mark - skipping trailing check for {symbol}")
                        # 🔥 A++ Strategy: Check 60-second protection
                        elif trail_data and should_skip_first_trailing_check(trail_data.get('entry_timestamp')):
                            elapsed = time.time() - trail_data.get('entry_timestamp', 0)
                            logger.info(f"   🛡️ 60-second protection active for {symbol} (elapsed: {elapsed:.1f}s)")
                        else:
                            # 🔥 Both conditions passed - perform trailing check
                            trailing_result = atlas.update_trailing_stop(uid, symbol, mark, lev, client)

                            if trailing_result and trailing_result.get('should_close'):
                                stop_price = trailing_result.get('stop_price')
                                stop_price_fmt = format_dynamic_price(stop_price, symbol, client)

                                logger.info(f"🎯 [Trailing Close Detected] {uid} {symbol} ({direction.upper()})")
                                logger.info(f"   Entry: {entry_fmt}")
                                logger.info(f"   Close price: {stop_price_fmt}")
                                logger.info(f"   Current: {mark_fmt}")
                                logger.info(f"   Final ROI: {roi:+.2f}% ({lev}x leverage)")

                                # Execute closure
                                close_success, close_pnl = close_position(
                                    client, symbol, direction,
                                    user_id=uid, reason="trailing_stop"
                                )

                                if close_success:
                                    final_pnl = close_pnl if close_pnl is not None else unrealized
                                    atlas.record_close(uid, symbol, final_pnl, use_unrealized_pnl=True)
                                    atlas.remove_trailing_stop(uid, symbol)

                                    profit_target = tier_conf['target_profit']
                                    excess_profit = roi - profit_target

                                    logger.info(
                                        f"✅ [Trailing Close Complete] {uid} {symbol} | ROI: {roi:+.2f}% | PNL: {final_pnl:+.2f} USDT | Target: {profit_target:.1f}% ✨")

                                    if excess_profit > 0:
                                        logger.info(f"   🎉 Target exceeded: +{excess_profit:.2f}%p")
                                else:
                                    logger.error(f"❌ [Trailing Close Failed] {uid} {symbol}")

                                continue

                        # 3️⃣ Trailing status display
                        if trail_data:
                            activated = trail_data.get('activated', False)
                            activation_pct = trail_data.get('activation_pct', 0)
                            distance_pct = trail_data.get('distance_pct', 0)

                            if activated:
                                if direction == 'long':
                                    peak_price = trail_data.get('highest_price', entry)
                                else:
                                    peak_price = trail_data.get('lowest_price', entry)

                                peak_fmt = format_dynamic_price(peak_price, symbol, client)
                                stop_price = trail_data.get('stop_price')

                                if stop_price:
                                    stop_fmt = format_dynamic_price(stop_price, symbol, client)

                                    if direction == 'long':
                                        peak_roi = ((peak_price - entry) / entry) * lev * 100
                                    else:
                                        peak_roi = ((entry - peak_price) / entry) * lev * 100

                                    expected_close_roi = peak_roi - distance_pct

                                    logger.info(
                                        f"   🎯 Trailing active! Current ROI: {roi:+.2f}% | Peak ROI: {peak_roi:+.2f}% ⭐")
                                    logger.info(
                                        f"   📊 Expected close ROI: {expected_close_roi:+.2f}% (stop: {stop_fmt}) | Target: {tier_conf['target_profit']:.1f}%")
                                    logger.info(
                                        f"   💰 Excess profit: {roi - tier_conf['target_profit']:+.2f}%p | Peak: {peak_fmt}")
                                else:
                                    logger.info(f"   🎯 Trailing active! Current ROI: {roi:+.2f}% | Peak: {peak_fmt}")
                            else:
                                needed = activation_pct - roi
                                logger.info(
                                    f"   ⏳ Trailing pending: {activation_pct:.1f}% needed (current {roi:+.2f}%, short {needed:.2f}%p) | Target: {tier_conf['target_profit']:.1f}%")
                        else:
                            logger.info(f"   ℹ️ Trailing not set | Target: {tier_conf['target_profit']:.1f}%")

                        # ==================== Closure checks end ====================

                except ValueError as e:
                    logger.error(f"❌ [값오류] {uid} {symbol}: {e}")
                except ConnectionError as e:
                    logger.error(f"❌ [연결오류] {uid} {symbol}: {e}")
                except KeyError as e:
                    logger.error(f"❌ [키오류] {uid} {symbol}: {e}")
                except Exception as e:
                    logger.exception(f"❌ [모니터링오류] {uid} {symbol if 'symbol' in locals() else 'N/A'}: {e}")
                    # 전체 스택 트레이스 출력

            # (3-1) Manual closure detection and auto-cleanup
            total_cleaned = 0
            for uid in users:
                try:
                    if uid not in atlas.trailing_stops or not atlas.trailing_stops[uid]:
                        continue

                    client = clients.get(uid)
                    if not client:
                        continue

                    acct = client.futures_account()
                    positions = acct.get('positions', [])

                    actual_positions = {
                        pos['symbol'] for pos in positions
                        if float(pos.get('positionAmt', 0)) != 0
                    }

                    trailing_symbols = set(atlas.trailing_stops[uid].keys())
                    orphaned_symbols = trailing_symbols - actual_positions

                    if orphaned_symbols:
                        logger.warning(f"\n⚠️ [{uid}] Manual closure detected: {len(orphaned_symbols)} positions")

                        for symbol in orphaned_symbols:
                            trail_data = atlas.trailing_stops[uid].get(symbol)
                            if trail_data:
                                entry_price = trail_data.get('entry_price', 0)
                                side = trail_data.get('side', 'unknown')

                                entry_fmt = format_dynamic_price(entry_price, symbol, client)

                                logger.warning(f"   🔄 {symbol} {side.upper()} cleanup")
                                logger.warning(f"      Entry: {entry_fmt}")
                                logger.warning(f"      Status: Trailing stop data only, no actual position")

                            atlas.remove_trailing_stop(uid, symbol)
                            total_cleaned += 1

                            logger.info(f"   ✅ {symbol} trailing stop auto-cleanup complete")

                except Exception as e:
                    logger.error(f"[Manual closure detection] {uid} error: {e}")

            if total_cleaned > 0:
                logger.info(f"\n🧹 Manual closure detection and cleanup: {total_cleaned} positions")

            # (4) Summary
            logger.info("\n" + "=" * 70)
            logger.info("🧾 [Monitoring Summary]")
            logger.info(f"   Positions checked: {total_checked}")
            logger.info(f"   Manual closure cleanup: {total_cleaned}")
            logger.info(f"   Active users: {len(users)}")
            logger.info(f"   Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            logger.info("=" * 70)

        except Exception as e:
            logger.exception(f"Monitoring loop error: {e}")
            await asyncio.sleep(3)


def run_async_monitor():
    """
    Wrapper function for running asyncio loop in separate thread
    Allows monitor_positions() to run in thread
    """
    import asyncio
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(monitor_positions())


# ========================================
# Webhook Endpoint
# ========================================

@app.route('/webhook', methods=['POST'])
def webhook():
    """TradingView webhook receiver"""
    try:
        data = request.get_json()
        if not data:
            return jsonify({'status': 'error', 'message': 'No data'}), 400

        logger.info(f"\n{'=' * 60}")
        logger.info(f"🔥 Webhook received: {data}")
        logger.info(f"{'=' * 60}")

        # Validate payload
        valid, error_msg = validate_webhook_payload(data)
        if not valid:
            logger.error(f"❌ Payload validation failed: {error_msg}")
            return jsonify({'status': 'error', 'message': error_msg}), 400

        # Check user
        user_id = data['user_id']

        # alluser broadcast
        if user_id.lower() == 'alluser':
            logger.info("📢 alluser broadcast detected")
            target_users = get_all_active_users()
            if not target_users:
                logger.warning("⚠️ No active users")
                return jsonify({'status': 'error', 'message': 'No active users'}), 400

            logger.info(f"📢 Target users: {target_users}")

            success_count = 0
            fail_count = 0

            for target_user in target_users:
                try:
                    user_data = data.copy()
                    user_data['user_id'] = target_user
                    result = process_single_user_webhook(user_data)
                    if result:
                        success_count += 1
                    else:
                        fail_count += 1
                except Exception as e:
                    logger.error(f"❌ {target_user} processing failed: {e}")
                    fail_count += 1

            logger.info(f"✅ alluser broadcast complete: {success_count} success, {fail_count} failed")
            return jsonify({
                'status': 'success',
                'message': f'Broadcast complete: {success_count}/{len(target_users)}',
                'success': success_count,
                'failed': fail_count
            }), 200

        # Individual user processing
        else:
            result = process_single_user_webhook(data)
            if result:
                return jsonify({'status': 'success', 'message': 'Webhook processed'}), 200
            else:
                return jsonify({'status': 'error', 'message': 'Webhook processing failed'}), 500

    except Exception as e:
        logger.exception(f"❌ Webhook error: {e}")
        return jsonify({'status': 'error', 'message': str(e)}), 500


def process_single_user_webhook(data: dict) -> bool:
    """Single user webhook processing"""
    try:
        user_id = data['user_id']

        if user_id not in clients:
            logger.error(f"❌ Unknown user: {user_id}")
            return False

        client = clients[user_id]
        user_cfg = user_configs[user_id]

        # Parse symbol and direction
        symbol, direction, parse_error = parse_webhook_data(data)
        if parse_error:
            logger.error(f"❌ Parse error: {parse_error}")
            return False

        logger.info(f"✅ Parse complete: {symbol} {direction}")

        # Leverage and margin mode
        leverage = data.get('leverage', user_cfg.get('leverage', 10))

        # Check balance
        balance = get_usdt_balance(client)
        if not balance or balance <= 0:
            logger.error(f"❌ Insufficient balance: {balance:.2f} USDT")
            return False

        # Check daily amount
        daily_amount = atlas.get_daily_amount(user_id)
        if not daily_amount or daily_amount <= 0:
            logger.warning(f"⚠️ Daily amount not set - auto-initializing")
            daily_amount = atlas.initialize_daily_position(user_id, balance, MAX_POSITIONS)

        # ATLAS calculation
        atlas_result = atlas.calculate_position(
            user_id=user_id,
            ticker=symbol
        )

        tier_name = atlas_result['tier_name']
        tier_ratio = atlas_result['tier_ratio']
        entry_amount = daily_amount * tier_ratio

        logger.info(
            f"[ATLAS] {user_id} {symbol} entry amount: {entry_amount:.2f} USDT (Tier: {tier_name}, multiplier: {tier_ratio})")

        # TIER_5 check
        if tier_name == 'TIER_5':
            logger.warning(f"🚨 {user_id} {symbol} TIER_5 reached - trading halted")
            return False

        logger.info(f"📊 ATLAS: {tier_name} | Step {atlas_result['step']} | Entry: {entry_amount:.2f} USDT")

        # Check current position
        current_side, current_qty, current_entry, current_pnl = get_current_position(client, symbol)

        # Position handling
        if current_side != 'none':
            if current_side == direction.lower():
                logger.info(f"ℹ️ Same direction position held - ignoring")
                return True

            else:
                logger.info(f"🔄 Opposite direction signal - switching position")

                # Close existing position
                close_success, close_pnl = close_position(client, symbol, current_side, user_id=user_id,
                                                          reason="reverse")

                if not close_success:
                    logger.error(f"❌ Closure failed")
                    return False

                # Record PNL
                if close_pnl is not None:
                    atlas.record_close(user_id, symbol, close_pnl, use_unrealized_pnl=True)
                else:
                    logger.warning(f"⚠️ PNL None - using alternative")

                # Reset step
                atlas.reset_step(user_id, symbol)

                # Remove trailing
                atlas.remove_trailing_stop(user_id, symbol)

                logger.info(f"✅ Closure complete")
                time.sleep(1)

        # 🆕 NEW: Check MAX_POSITIONS limit for new entries
        else:
            # Query current total positions
            try:
                acct = client.futures_account()
                active_positions = [
                    p for p in acct['positions']
                    if float(p.get('positionAmt', 0)) != 0
                ]

                current_position_count = len(active_positions)

                # Check if MAX_POSITIONS limit reached
                if current_position_count >= MAX_POSITIONS:
                    logger.warning(f"\n{'─' * 70}")
                    logger.warning(f"🚫 [{user_id}] MAX_POSITIONS limit reached")
                    logger.warning(f"   Current positions: {current_position_count}/{MAX_POSITIONS}")
                    logger.warning(f"   Active symbols: {[p['symbol'] for p in active_positions]}")
                    logger.warning(f"   Rejected signal: {symbol} {direction}")
                    logger.warning(f"{'─' * 70}")
                    return False  # 🚫 Signal rejected

                logger.info(
                    f"✅ Position check passed: {current_position_count}/{MAX_POSITIONS} - accepting {symbol} signal")

            except Exception as e:
                logger.error(f"❌ Position count check failed: {e}")
                return False

        # New entry
        enter_result, quantity, entry_price = enter_position(
            client, symbol, direction,
            entry_amount, leverage
        )

        if enter_result and entry_price > 0:
            # Increment step
            new_step = atlas.increment_step(user_id, symbol)

            # Initialize trailing stop
            tier_config = atlas_result['tier_config']
            atlas.init_trailing_stop(
                user_id,
                symbol,
                entry_price,
                direction.lower(),
                tier_config
            )

            entry_formatted = format_dynamic_price(entry_price, symbol, client)

            logger.info(f"✅ [Entry Complete] {symbol} {direction}")
            logger.info(f"   Quantity: {quantity}")
            logger.info(f"   Entry: {entry_formatted}")
            logger.info(f"   Margin: {entry_amount:.2f} USDT")
            logger.info(f"   Step: {new_step}")
            logger.info(
                f"   Trailing: Activation {tier_config['trailing_activation']}% / Distance {tier_config['trailing_distance']}%")

            # 🆕 v4.4.0: 진입 후 10초 빠른 손절 체크 (비동기)
            try:
                asyncio.create_task(
                    initial_stoploss_check(user_id, symbol, client, delay=10)
                )
                logger.info(f"⚡ [빠른체크] {symbol} 10초 후 손절 체크 예약됨")
            except Exception as e:
                logger.error(f"❌ [빠른체크예약실패] {symbol}: {e}")

            return True
        else:
            logger.error(f"❌ Entry failed")
            return False

    except Exception as e:
        logger.exception(f"❌ Webhook processing error: {e}")
        return False



# ========================================
# Health Check
# ========================================

@app.route('/health', methods=['GET'])
def health_check():
    """Server status check"""
    return jsonify({
        'status': 'healthy',
        'users': len(clients),
        'active_users': ACTIVE_USERS,
        'timestamp': datetime.now().isoformat()
    }), 200


@app.route('/status', methods=['GET'])
def status_check():
    """Detailed server status check"""
    try:
        status_data = {
            'server': {
                'uptime': datetime.now().isoformat(),
                'active_users': len(clients),
                'user_list': ACTIVE_USERS
            },
            'atlas': {
                'active_positions': len(atlas.trailing_stops) if atlas else 0
            },
            'positions': {}
        }

        for user_id, client in clients.items():
            try:
                positions = client.futures_account()['positions']
                active_pos = [
                    {
                        'symbol': pos['symbol'],
                        'side': 'long' if float(pos['positionAmt']) > 0 else 'short',
                        'quantity': abs(float(pos['positionAmt'])),
                        'entry_price': float(pos['entryPrice']),
                        'unrealized_pnl': float(pos['unRealizedProfit'])
                    }
                    for pos in positions if float(pos['positionAmt']) != 0
                ]

                status_data['positions'][user_id] = {
                    'count': len(active_pos),
                    'positions': active_pos
                }
            except Exception as e:
                status_data['positions'][user_id] = {'error': str(e)}

        return jsonify(status_data), 200

    except Exception as e:
        return jsonify({
            'status': 'error',
            'message': str(e)
        }), 500


@app.route('/atlas/stats', methods=['GET'])
def atlas_stats():
    """ATLAS statistics query"""
    try:
        if not atlas:
            return jsonify({'error': 'ATLAS engine not initialized'}), 500

        stats = {
            'users': {}
        }

        for user_id in ACTIVE_USERS:
            user_stats = {
                'daily_amount': atlas.get_daily_amount(user_id),
                'positions': {},
                'trailing_stops': []
            }

            for key, step_data in atlas.position_steps.items():
                if key.startswith(f"{user_id}_"):
                    ticker = key.replace(f"{user_id}_", "")

                    cumulative_loss = atlas.get_cumulative_loss(user_id, ticker)
                    tier = atlas.determine_tier(user_id, cumulative_loss)

                    user_stats['positions'][ticker] = {
                        'step': step_data['step'],
                        'cumulative_loss': cumulative_loss,
                        'tier': tier,
                        'history': atlas.get_trade_history(user_id, ticker)
                    }

            for key, trail_data in atlas.trailing_stops.items():
                if key.startswith(f"{user_id}_"):
                    ticker = key.replace(f"{user_id}_", "")
                    user_stats['trailing_stops'].append({
                        'ticker': ticker,
                        'activated': trail_data.get('activated', False),
                        'entry_price': trail_data.get('entry_price', 0),
                        'stop_price': trail_data.get('stop_price', 0)
                    })

            stats['users'][user_id] = user_stats

        return jsonify(stats), 200

    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/atlas/reset/<user_id>/<ticker>', methods=['POST'])
def reset_position(user_id, ticker):
    """Reset specific position (admin)"""
    try:
        if user_id not in clients:
            return jsonify({'error': 'Unknown user'}), 404

        atlas.reset_step(user_id, ticker)

        if atlas.cumulative_losses:
            key = f"{user_id}_{ticker}"
            if key in atlas.cumulative_losses:
                del atlas.cumulative_losses[key]

        atlas.remove_trailing_stop(user_id, ticker)

        logger.info(f"✅ [Admin] {user_id} {ticker} reset complete")

        return jsonify({
            'status': 'success',
            'message': f'{user_id} {ticker} reset complete'
        }), 200

    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/atlas/daily-reset/<user_id>', methods=['POST'])
def manual_daily_reset(user_id):
    """Manual daily reset (admin)"""
    try:
        if user_id not in clients:
            return jsonify({'error': 'Unknown user'}), 404

        client = clients[user_id]
        balance = get_usdt_balance(client)

        if not balance or balance <= 0:
            return jsonify({'error': 'Balance query failed'}), 500

        daily_amount = atlas.initialize_daily_position(user_id, balance, max_positions=MAX_POSITIONS)

        logger.info(f"✅ [Admin] {user_id} daily reset complete (balance: {balance:.2f} USDT)")

        return jsonify({
            'status': 'success',
            'message': f'{user_id} daily reset complete',
            'balance': balance,
            'daily_amount': daily_amount
        }), 200

    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/precision/cache', methods=['GET'])
def get_precision_cache():
    """Precision cache query (debugging)"""
    try:
        return jsonify({
            'price_precision': PRICE_PRECISION_CACHE,
            'quantity_precision': PRECISION_CACHE,
            'cache_size': {
                'price': len(PRICE_PRECISION_CACHE),
                'quantity': len(PRECISION_CACHE)
            }
        }), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/precision/test/<symbol>', methods=['GET'])
def test_precision(symbol):
    """Test precision for specific symbol"""
    try:
        symbol = symbol.upper()

        client = list(clients.values())[0] if clients else None
        if not client:
            return jsonify({'error': 'No client'}), 500

        ticker = client.futures_symbol_ticker(symbol=symbol)
        current_price = float(ticker['price'])

        price_precision = get_price_precision(symbol, current_price)
        formatted_price = format_dynamic_price(current_price, symbol, client)

        atlas_precision = None
        if atlas and hasattr(atlas, 'precision_manager'):
            atlas_precision = atlas.precision_manager.get_precision(symbol, client, current_price)

        return jsonify({
            'symbol': symbol,
            'current_price': current_price,
            'price_precision': price_precision,
            'formatted_price': formatted_price,
            'atlas_precision': atlas_precision,
            'cached': {
                'price': symbol in PRICE_PRECISION_CACHE,
                'quantity': symbol in PRECISION_CACHE
            }
        }), 200

    except Exception as e:
        return jsonify({'error': str(e)}), 500


# ========================================
# Additional Utility Functions
# ========================================

def format_summary_report():
    """Generate server summary report"""
    report = []
    report.append("\n" + "=" * 60)
    report.append("📊 FTS-ATLAS Server Status")
    report.append("=" * 60)
    report.append(f"Active users: {len(clients)}")

    for user_id in ACTIVE_USERS:
        report.append(f"\n[{user_id}]")

        daily_amount = atlas.get_daily_amount(user_id)
        report.append(f"  Daily amount: {daily_amount:.2f} USDT")

        client = clients.get(user_id)
        if client:
            try:
                positions = client.futures_account()['positions']
                active = [p for p in positions if float(p['positionAmt']) != 0]
                report.append(f"  Active positions: {len(active)}")

                for pos in active:
                    symbol = pos['symbol']
                    side = 'LONG' if float(pos['positionAmt']) > 0 else 'SHORT'
                    unrealized = float(pos['unRealizedProfit'])
                    report.append(f"    - {symbol} {side}: ${unrealized:+.2f}")
            except:
                pass

    report.append("\n" + "=" * 60)
    return "\n".join(report)


def cleanup_old_logs():
    """Clean up old log files (30+ days)"""
    try:
        logs_dir = Path('logs')
        if not logs_dir.exists():
            return

        cutoff_date = datetime.now() - timedelta(days=30)

        for log_file in logs_dir.glob('*.log*'):
            if log_file.stat().st_mtime < cutoff_date.timestamp():
                log_file.unlink()
                logger.info(f"🗑️ Deleted old log: {log_file.name}")

    except Exception as e:
        logger.error(f"Log cleanup failed: {e}")


def check_system_health():
    """System health check"""
    try:
        health_issues = []

        # 1. Check client connections
        for user_id, client in clients.items():
            try:
                client.futures_account()
            except Exception as e:
                health_issues.append(f"❌ {user_id} API disconnected: {e}")

        # 2. Check ATLAS engine
        if not atlas:
            health_issues.append("❌ ATLAS engine not initialized")

        # 3. Check data directory
        if not os.path.exists('data'):
            health_issues.append("❌ data directory missing")

        # 4. Check disk space
        data_size = sum(f.stat().st_size for f in Path('data').rglob('*') if f.is_file())
        if data_size > 100 * 1024 * 1024:  # 100MB+
            health_issues.append(f"⚠️ Data size: {data_size / 1024 / 1024:.1f}MB")

        if health_issues:
            logger.warning("⚠️ System health check issues:")
            for issue in health_issues:
                logger.warning(f"  {issue}")
        else:
            logger.info("✅ System health check normal")

        return len(health_issues) == 0

    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return False


# ========================================
# Main Execution
# ========================================

if __name__ == '__main__':
    logger.info(f"\n{'=' * 60}")
    logger.info("🚀 FTS-ATLAS Webhook Server")
    logger.info(f"⚙️ Monitor interval: {MONITOR_INTERVAL}s")
    logger.info(f"📊 Max positions: {MAX_POSITIONS}")
    logger.info(f"{'=' * 60}\n")

    # Load config
    load_config()

    # Sync trailing stops
    sync_trailing_stops()

    # System health check
    check_system_health()

    # Clean up old logs
    cleanup_old_logs()

    # Start background thread
    monitor_thread = threading.Thread(target=run_async_monitor, daemon=True)
    monitor_thread.start()
    logger.info("✅ Position monitoring started")

    # Print summary report
    logger.info(format_summary_report())

    # Start Flask server
    logger.info(f"\n🌐 Webhook server starting: http://0.0.0.0:5454")
    logger.info(f"📡 Webhook URL: http://your-server:5454/webhook")
    logger.info(f"💡 API endpoints:")
    logger.info(f"   - GET  /health - Server status")
    logger.info(f"   - GET  /status - Detailed status")
    logger.info(f"   - GET  /atlas/stats - ATLAS statistics")
    logger.info(f"   - POST /atlas/reset/<user>/<ticker> - Reset position")
    logger.info(f"   - POST /atlas/daily-reset/<user> - Daily reset")
    logger.info(f"   - GET  /precision/cache - Precision cache query")
    logger.info(f"   - GET  /precision/test/<symbol> - Precision test")
    logger.info(f"💡 Ready!\n")

    app.run(host='0.0.0.0', port=5454, debug=False)