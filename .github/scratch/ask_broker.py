import socket, struct
s = socket.create_connection(("localhost", 9092), 5)
s.settimeout(10)
# ApiVersions v0, correlation id 7, client id "x"
body = struct.pack(">hhih", 18, 0, 7, 1) + b"x"
s.sendall(struct.pack(">i", len(body)) + body)
head = s.recv(8)
print("ApiVersions answered:", struct.unpack(">ii", head))
