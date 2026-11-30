import ipaddress
import socket

BUFFER_SIZE = 1024
CONNECT_TIMEOUT = 10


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
            sock.settimeout(None)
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


def main():
    sock = connect()

    with sock:
        while True:
            message = input("Enter a message to send (or 'quit' to exit): ")
            if message.strip().lower() == "quit":
                print("Closing connection.")
                break
            if not message:
                continue

            try:
                sock.sendall(message.encode("utf-8"))
                data = sock.recv(BUFFER_SIZE)
            except OSError as e:
                print(f"Error: lost connection to the server ({e}).")
                break

            if not data:
                print("The server closed the connection.")
                break

            print(f"Server response: {data.decode('utf-8', errors='replace')}\n")


if __name__ == "__main__":
    main()