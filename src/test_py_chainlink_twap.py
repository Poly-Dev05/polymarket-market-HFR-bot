import asyncio

from polymarket import AsyncPublicClient
from polymarket.streams import CryptoPricesChainlinkTwapSpec


async def main() -> None:
    async with AsyncPublicClient() as client:
        async with await client.subscribe(
            CryptoPricesChainlinkTwapSpec(
                window_seconds=30,
                symbols=["btc/usd"],
            )
        ) as stream:
            async for event in stream:
                print(
                    event.payload.symbol,
                    event.payload.value,
                    event.payload.window_seconds,
                    event.payload.timestamp,
                )


asyncio.run(main())