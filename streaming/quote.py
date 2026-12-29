import asyncio
import json
import logging
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from ssi_sdk import AsyncAuth, AsyncStream
from streaming.config import SSI_CONFIG, CHANNEL_QUOTE, REDIS
from streaming.list import INDICES

UNSCALED = set(INDICES) | {"HNXUPCOMINDEX"}

VN_TZ = timezone(timedelta(hours=7))
logger = logging.getLogger(__name__)


def format_message(data):
    symbol = data.get("symbol")
    trading_time = data.get("trading_time")

    if not symbol or not trading_time:
        return None

    time = str(trading_time)[:19].replace("/", "-")

    bid_prices = data.get("bid_prices") or []
    bid_volumes = data.get("bid_volumes") or []
    ask_prices = data.get("ask_prices") or []
    ask_volumes = data.get("ask_volumes") or []

    def price(v):
        if v is None:
            return None
        return v if symbol in UNSCALED or symbol.startswith(("41I", "41B", "VN30F", "VN100F")) else v / 1000

    result = {
        "symbol": symbol,
        "time": time,
        "buyPrice1": price(bid_prices[0]) if len(bid_prices) > 0 else None,
        "buyVol1": bid_volumes[0] if len(bid_volumes) > 0 else None,
        "buyPrice2": price(bid_prices[1]) if len(bid_prices) > 1 else None,
        "buyVol2": bid_volumes[1] if len(bid_volumes) > 1 else None,
        "buyPrice3": price(bid_prices[2]) if len(bid_prices) > 2 else None,
        "buyVol3": bid_volumes[2] if len(bid_volumes) > 2 else None,
        "sellPrice1": price(ask_prices[0]) if len(ask_prices) > 0 else None,
        "sellVol1": ask_volumes[0] if len(ask_volumes) > 0 else None,
        "sellPrice2": price(ask_prices[1]) if len(ask_prices) > 1 else None,
        "sellVol2": ask_volumes[1] if len(ask_volumes) > 1 else None,
        "sellPrice3": price(ask_prices[2]) if len(ask_prices) > 2 else None,
        "sellVol3": ask_volumes[2] if len(ask_volumes) > 2 else None,
    }

    return {k: v for k, v in result.items() if v is not None}


async def on_market_data(msg):
    try:
        if isinstance(msg, dict):
            data = msg
        else:
            data = asdict(msg)
            if hasattr(msg, "type"):
                data["type"] = msg.type.value if hasattr(msg.type, "value") else msg.type

        quote = format_message(data)
        if quote:
            payload = json.dumps(quote, ensure_ascii=False)
            await REDIS.publish(CHANNEL_QUOTE, payload)
            updated_at = datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            await REDIS.hset("quote", quote["symbol"], json.dumps({**quote, "updatedAt": updated_at}))
    except Exception:
        logger.exception("Quote message error")


async def _stream_symbol_quote(symbols):
    async with AsyncAuth(SSI_CONFIG) as auth:
        await auth.authenticate()
        async with AsyncStream(auth) as stream:
            stream.streaming.on_data = on_market_data
            await stream.streaming.connect()
            await stream.streaming.subscribe_symbol_quote(symbols)
            await stream.streaming.wait()


def stream_symbol_quote(symbols):
    asyncio.run(_stream_symbol_quote(symbols))
