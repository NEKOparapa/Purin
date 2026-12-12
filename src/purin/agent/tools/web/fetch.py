"""Restrict DDGS page reads, including redirects, to public destinations."""

import asyncio
from contextlib import ExitStack
from ipaddress import ip_address, ip_network
from secrets import token_hex

from ddgs import DDGS

# Some system VPNs resolve public domains to virtual addresses in the benchmark range.
_VIRTUAL = ip_network("198.18.0.0/15")


async def _copy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while chunk := await reader.read(65536):
            writer.write(chunk)
            await writer.drain()
    finally:
        writer.close()


async def _connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, token: str) -> None:
    # DDGS.extract follows redirects internally. SOCKS5 supplies the resolved IP
    # of every connection, so we can check it and connect without another lookup.
    try:
        async with asyncio.timeout(5):
            if await reader.readexactly(3) != b"\x05\x01\x02":
                return
            writer.write(b"\x05\x02")
            auth = b"\x01\x03web\x20" + token.encode("ascii")
            if await reader.readexactly(len(auth)) != auth:
                return
            writer.write(b"\x01\x00")
            request = await reader.readexactly(4)
            if request[:3] != b"\x05\x01\x00" or request[3] not in (1, 4):
                return
            address = ip_address(await reader.readexactly(4 if request[3] == 1 else 16))
            port = int.from_bytes(await reader.readexactly(2))
            if address.is_multicast or not (address.is_global or address in _VIRTUAL):
                return
            remote, upstream = await asyncio.open_connection(str(address), port)
        writer.write(b"\x05\x00\x00\x01" + bytes(6))
        await asyncio.gather(_copy(reader, upstream), _copy(remote, writer))
    except (OSError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


async def extract(url: str, seconds: int) -> str:
    token = token_hex(16)

    def connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        connections.callback(writer.close)
        connections.callback(asyncio.create_task(_connect(reader, writer, token)).cancel)

    async with await asyncio.start_server(connect, "127.0.0.1", 0) as server:
        with ExitStack() as connections:
            port = server.sockets[0].getsockname()[1]
            client = DDGS(proxy=f"socks5://web:{token}@127.0.0.1:{port}", timeout=seconds)
            page = await asyncio.to_thread(client.extract, url, fmt="text_markdown")
    content = page.get("content")
    if not isinstance(content, str):
        raise ValueError("Invalid Markdown")
    return content
