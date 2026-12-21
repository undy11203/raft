import argparse
import asyncio
import os
import time

from aiohttp import ClientSession, ClientTimeout


async def send_value(session, url, semaphore, request_id, key, value_size, results):
    async with semaphore:
        started = time.perf_counter()
        try:
            value = os.urandom((value_size + 1) // 2).hex()[:value_size]
            async with session.post(url, json={"key": key, "value": value}) as response:
                body = await response.read()
                elapsed = time.perf_counter() - started
                results.append(response.status)
                print(
                    f"request={request_id:03d} status={response.status} "
                    f"elapsed={elapsed:.3f}s "
                    f"response={body.decode('utf-8', errors='replace')}"
                )
        except Exception as error:
            results.append(None)
            print(f"request={request_id:03d} error={type(error).__name__}: {error}")


async def main():
    parser = argparse.ArgumentParser(description="Send concurrent random large values to /query")
    parser.add_argument("url", nargs="?", default="http://127.0.0.1:8001/query")
    parser.add_argument("--requests", type=int, default=10)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--size-mib", type=float, default=3)
    parser.add_argument("--timeout", type=float, default=60, help="request timeout")
    args = parser.parse_args()

    if args.requests < 1 or args.concurrency < 1 or args.size_mib <= 0:
        parser.error("requests, concurrency and size-mib must be positive")

    value_size = int(args.size_mib * 1024**2)
    key_prefix = f"large-load:{time.time_ns()}"
    semaphore = asyncio.Semaphore(args.concurrency)
    results = []
    started = time.perf_counter()

    async with ClientSession(timeout=ClientTimeout(total=args.timeout)) as session:
        tasks = [
            asyncio.create_task(send_value(
                session,
                args.url,
                semaphore,
                request_id,
                f"{key_prefix}:{request_id}",
                value_size,
                results,
            ))
            for request_id in range(1, args.requests + 1)
        ]
        await asyncio.gather(*tasks)

    total_elapsed = time.perf_counter() - started
    successes = sum(status == 200 for status in results)
    speed = successes * value_size / total_elapsed / 1024**2
    print(
        f"\nSummary: success={successes}/{args.requests}, random_value_size={value_size} bytes, "
        f"concurrency={args.concurrency}, total={total_elapsed:.3f}s, "
        f"payload_speed={speed:.1f} MiB/s"
    )
    if successes != args.requests:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
