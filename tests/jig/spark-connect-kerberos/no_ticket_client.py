#!/usr/bin/python
# Opens a SASL GSSAPI handshake with the metastore as a client without a Kerberos ticket would have
# to: a token that is no service ticket. A kerberized metastore answers with a SASL BAD or ERROR frame
# for "GSS initiate failed" and closes the connection. A metastore without SASL sends no such frame.
import socket
import struct
import sys

# TSaslTransport frames: a status byte, a big-endian length, the payload.
START, OK, BAD, ERROR = 1, 2, 3, 4


def frame(status, payload):
    return struct.pack(">bi", status, len(payload)) + payload


reply = b""
try:
    with socket.create_connection(("hive-metastore", 9083), timeout=30) as conn:
        conn.sendall(frame(START, b"GSSAPI") + frame(OK, b"no ticket"))
        while chunk := conn.recv(65536):
            reply += chunk
except TimeoutError:
    pass

if len(reply) < 5 or reply[0] not in (BAD, ERROR):
    sys.exit(f"no SASL BAD or ERROR frame in the reply: {reply[:200]!r}")
(length,) = struct.unpack(">i", reply[1:5])
message = reply[5 : 5 + length].decode("utf-8", "replace")
if "GSS initiate failed" not in message:
    sys.exit(f"the metastore refused for another reason: {message}")
print(f"refused: {message}")
