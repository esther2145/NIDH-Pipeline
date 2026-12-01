import asyncio
import os

import nats
from nats.js.api import RetentionPolicy, StorageType, StreamConfig


STREAMS = (
    ("VACCINATION_P0", ["vaccination.p0"]),
    ("VACCINATION_P1", ["vaccination.p1"]),
    ("VACCINATION_P2", ["vaccination.p2"]),
    (
        "TEMPERATURE",
        ["temperature.readings"]
        + [f"temperature.p{partition}" for partition in range(6)],
    ),
)


async def main():
    servers = os.getenv(
        "NATS_SERVERS",
        "nats://nats1:4222,nats://nats2:4222,nats://nats3:4222",
    ).split(",")
    connection = None
    for attempt in range(30):
        try:
            connection = await nats.connect(
                servers=servers,
                connect_timeout=3,
                max_reconnect_attempts=-1,
            )
            break
        except Exception as exc:
            print(f"NATS initialization attempt {attempt + 1} failed: {exc}", flush=True)
            await asyncio.sleep(2)
    if connection is None:
        raise RuntimeError("Could not connect to the NATS cluster")
    jetstream = connection.jetstream()
    try:
        for name, subjects in STREAMS:
            config = StreamConfig(
                name=name,
                subjects=subjects,
                storage=StorageType.FILE,
                retention=RetentionPolicy.LIMITS,
                num_replicas=3,
                duplicate_window=600,
                max_age=7 * 24 * 60 * 60,
            )
            for attempt in range(30):
                try:
                    await jetstream.stream_info(name)
                except nats.js.errors.NotFoundError:
                    try:
                        await jetstream.add_stream(config=config)
                    except Exception:
                        if attempt == 29:
                            raise
                        await asyncio.sleep(2)
                        continue
                except Exception:
                    if attempt == 29:
                        raise
                    await asyncio.sleep(2)
                    continue
                else:
                    try:
                        await jetstream.update_stream(config=config)
                    except Exception:
                        if attempt == 29:
                            raise
                        await asyncio.sleep(2)
                        continue
                break
            else:
                raise RuntimeError(f"Could not configure stream {name}")
            print(f"Stream {name} is configured", flush=True)
    finally:
        await connection.drain()


if __name__ == "__main__":
    asyncio.run(main())
