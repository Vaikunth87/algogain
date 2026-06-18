"""Smoke test for Delta Exchange order placement.

Picks the first testnet account in the DB and places ONE tiny market order
on BTCUSD perpetual (1 contract = $1 notional). Prints Delta's full response.

Run inside backend container:
  docker-compose exec backend python scripts/test_delta_order.py
"""
import asyncio
import sys

from sqlalchemy import select

from app.core.encryption import decrypt_api_key
from app.db.session import async_session_maker
from app.models.exchange_account import ExchangeAccount
from app.services.exchange.delta_trading import DeltaTradingClient


SYMBOL = "BTCUSD"
SIZE = 1
SIDE = "buy"


async def main():
    async with async_session_maker() as db:
        result = await db.execute(
            select(ExchangeAccount).where(
                ExchangeAccount.exchange == "delta_exchange",
                ExchangeAccount.is_testnet.is_(True),
            ).limit(1)
        )
        account = result.scalar_one_or_none()
        if not account:
            print("No testnet Delta account found in DB.")
            sys.exit(1)

        print(f"Using account: id={account.id} label={account.label}")
        api_key = decrypt_api_key(account.api_key_enc, account.user_id)
        api_secret = decrypt_api_key(account.api_secret_enc, account.user_id)

    client = DeltaTradingClient(api_key=api_key, api_secret=api_secret, testnet=True)

    print("\n[1/3] Fetching balances (auth check)...")
    try:
        balances = await client.get_balances()
        print(f"  OK -> {balances}")
    except Exception as e:
        print(f"  FAIL: {e}")
        sys.exit(1)

    print(f"\n[2/3] Looking up product_id for {SYMBOL}...")
    product = await client.get_product(SYMBOL)
    if not product:
        print(f"  FAIL: product {SYMBOL} not found")
        sys.exit(1)
    product_id = product["id"]
    print(f"  OK -> product_id={product_id}")

    print(f"\n[3/3] Placing market {SIDE} {SIZE} contract on {SYMBOL} (product_id={product_id})...")
    try:
        order = await client.place_order(
            product_id=product_id,
            side=SIDE,
            size=SIZE,
            order_type="market_order",
        )
        print(f"  OK -> {order}")
    except Exception as e:
        print(f"  FAIL: {e}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
