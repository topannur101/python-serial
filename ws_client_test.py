import argparse
import asyncio
import json

from websockets.legacy.client import connect


async def main(url: str, raw: bool) -> None:
    async with connect(url) as ws:
        print(f"connected: {url}")
        async for msg in ws:
            if raw:
                print(msg)
            else:
                try:
                    obj = json.loads(msg)
                    print(obj.get("data", obj))
                except Exception:
                    print(msg)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="ws://127.0.0.1:8765/")
    p.add_argument("--raw", action="store_true")
    args = p.parse_args()
    asyncio.run(main(args.url, args.raw))

