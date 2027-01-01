"""Passes the bytes of a Kafka connection on, and cuts it once: when a refusal with
INVALID_RECORD is on its way to the client. Usage: drop.py LISTEN TARGET"""
import socket
import struct
import sys
import threading

REFUSED = struct.pack(">hq", 87, -1)
dropped = threading.Event()


def exactly(sock, count):
    data = b""
    while len(data) < count:
        more = sock.recv(count - len(data))
        if not more:
            raise ConnectionError
        data += more
    return data


def passes(source, target, answers):
    try:
        while True:
            size = exactly(source, 4)
            frame = exactly(source, struct.unpack(">i", size)[0])
            if answers and REFUSED in frame and not dropped.is_set():
                dropped.set()
                print("DROP the connection is cut before this refusal reaches the client")
                break
            target.sendall(size + frame)
    except OSError:
        pass
    for sock in (source, target):
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


listener = socket.create_server(("127.0.0.1", int(sys.argv[1])))
while True:
    client, _ = listener.accept()
    gateway = socket.create_connection(("127.0.0.1", int(sys.argv[2])))
    for args in ((client, gateway, False), (gateway, client, True)):
        threading.Thread(target=passes, args=args, daemon=True).start()
