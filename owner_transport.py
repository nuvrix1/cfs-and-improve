"""Verify the Linux owner of an accepted loopback connection before sending HTTP data."""

import asyncio
import ipaddress
import os
import sys
import time


def _address(address, port):
    # Linux prints each native-endian 32-bit word of an address separately.
    packed = address.packed
    words = (int.from_bytes(packed[i:i + 4], sys.byteorder) for i in range(0, len(packed), 4))
    return "".join(f"{word:08X}" for word in words) + f":{port:04X}"


def _peer_uid(table, server, client):
    path = "/proc/self/net/" + table
    try:
        with open(path, "rb") as source:
            remote, local = server.encode("ascii"), client.encode("ascii")
            for line in source:
                fields = line.split()
                if (len(fields) >= 10 and fields[1] == remote and fields[2] == local
                        and fields[3] == b"01" and int(fields[9]) > 0):
                    return int(fields[7])
    except FileNotFoundError:
        # IPv6 is optional on IPv4-only installations.
        if table != "tcp6":
            raise
    return None


def verify_peer(sock, trusted_uids):
    """Authenticate the accepted server socket of this exact connection."""
    server, client = sock.getpeername(), sock.getsockname()
    remote, local = ipaddress.ip_address(server[0]), ipaddress.ip_address(client[0])
    if remote.version == 6 and remote.ipv4_mapped is not None:
        remote, local = remote.ipv4_mapped, local.ipv4_mapped
    if local is None or not (local.is_loopback and remote.is_loopback):
        raise PermissionError("Owner service must be on loopback")
    if remote.version == 4:
        # A dual-stack listener can accept an IPv4 client on a tcp6 socket.
        pairs = [("tcp", remote, local), ("tcp6", ipaddress.IPv6Address("::ffff:" + str(remote)),
                                         ipaddress.IPv6Address("::ffff:" + str(local)))]
    else:
        pairs = [("tcp6", remote, local)]
    entries = [(table, _address(peer, server[1]), _address(own, client[1])) for table, peer, own in pairs]
    deadline = time.monotonic() + 0.5
    while True:
        for table, peer, own in entries:
            uid = _peer_uid(table, peer, own)
            if uid is not None:
                if uid not in trusted_uids:
                    raise PermissionError("Owner service identity mismatch")
                return
        # The TCP handshake can finish before the server has called accept().
        if time.monotonic() >= deadline:
            raise PermissionError("Owner service identity unavailable")
        time.sleep(0.01)


def owner_connector(*, trusted_uids, **kwargs):
    import aiohttp

    owners = frozenset(trusted_uids)

    class OwnerConnector(aiohttp.TCPConnector):
        async def _wrap_create_connection(self, *args, **connection_kwargs):
            transport, protocol = await super()._wrap_create_connection(*args, **connection_kwargs)
            try:
                await asyncio.to_thread(verify_peer, transport.get_extra_info("socket"), owners)
            except BaseException:
                transport.abort()
                raise
            return transport, protocol

    return OwnerConnector(**kwargs)
