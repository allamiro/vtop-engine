"""relay.py <listen port>:<port> ...: pass TCP connections on, on 127.0.0.1."""
import asyncio
import sys


async def copy(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()


def to(port):
    async def serve(reader, writer):
        try:
            there = await asyncio.open_connection("127.0.0.1", port)
        except OSError:
            writer.close()
            return
        await asyncio.gather(copy(reader, there[1]), copy(there[0], writer))

    return serve


async def main():
    for pair in sys.argv[1:]:
        listen, port = map(int, pair.split(":"))
        await asyncio.start_server(to(port), "127.0.0.1", listen)
    await asyncio.Event().wait()


asyncio.run(main())
