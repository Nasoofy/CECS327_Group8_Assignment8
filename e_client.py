"""TCP client for the distributed IoT system (built on the Assignment 6 echo client).

Same prompts, IP/port validation and connection error handling as before. New: it only
accepts the three supported queries; anything else is rejected locally with a friendly
message and never sent to the server.
"""
import ipaddress
import json
import socket

from protocol import REJECT_MESSAGE, SUPPORTED_QUERIES, match_query

BUFFER_SIZE = 4096
CONNECT_TIMEOUT = 10
RESPONSE_TIMEOUT = 120   # distributed queries may take a few seconds


def get_ip():
    while True:
        text = input("Enter the server IP address: ").strip()
        try:
            ipaddress.IPv4Address(text)
            return text
        except ValueError:
            print(f"Error: '{text}' is not a valid IPv4 address (example: 192.168.1.25).\n")


def get_port():
    while True:
        text = input("Enter the server port number: ").strip()
        if text.isdigit() and 1 <= int(text) <= 65535:
            return int(text)
        print("Error: port must be a whole number between 1 and 65535.\n")


def connect():
    while True:
        ip = get_ip()
        port = get_port()

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(CONNECT_TIMEOUT)
        try:
            sock.connect((ip, port))
            sock.settimeout(RESPONSE_TIMEOUT)
            print(f"Connected to {ip}:{port}\n")
            return sock
        except ConnectionRefusedError:
            print(f"Error: connection refused by {ip}:{port}. "
                  "Is the server running on that port?\n")
        except socket.timeout:
            print(f"Error: timed out connecting to {ip}:{port}. Check the IP address, "
                  "port forwarding, and firewall settings.\n")
        except OSError as e:
            print(f"Error: could not connect to {ip}:{port} ({e}).\n")
        sock.close()


def recv_line(sock):
    """Read one newline-terminated reply. Answers are longer than one recv(), so loop."""
    buf = b""
    while b"\n" not in buf:
        chunk = sock.recv(BUFFER_SIZE)
        if not chunk:
            return None
        buf += chunk
    return buf.split(b"\n", 1)[0]


def main():
    sock = connect()

    print("Supported queries:")
    for i, q in enumerate(SUPPORTED_QUERIES, 1):
        print(f"  {i}. {q}")
    print()

    with sock:
        while True:
            message = input("Enter a query (or 'quit' to exit): ").strip()
            if message.lower() == "quit":
                print("Closing connection.")
                break
            if not message:
                continue
            if match_query(message) is None:          # client-side validation
                print(REJECT_MESSAGE + "\n")
                continue

            try:
                sock.sendall((json.dumps({"query": message}) + "\n").encode("utf-8"))
                line = recv_line(sock)
            except socket.timeout:
                print("Error: the server took too long to answer.\n")
                continue
            except OSError as e:
                print(f"Error: lost connection to the server ({e}).")
                break

            if line is None:
                print("The server closed the connection.")
                break

            print("\n" + json.loads(line.decode("utf-8", errors="replace"))["text"] + "\n")


if __name__ == "__main__":
    main()
