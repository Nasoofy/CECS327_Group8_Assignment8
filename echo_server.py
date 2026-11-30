import socket
import threading

BUFFER_SIZE = 1024
HOST = "0.0.0.0"


def get_port():
    while True:
        text = input("Enter the port number for the server to listen on: ").strip()
        if text.isdigit() and 1 <= int(text) <= 65535:
            return int(text)
        print("Error: port must be a whole number between 1 and 65535.\n")


def handle_client(conn, addr):
    print(f"[+] Connected to client {addr[0]}:{addr[1]}")
    with conn:
        while True:
            try:
                data = conn.recv(BUFFER_SIZE)
            except (ConnectionResetError, ConnectionAbortedError):
                break
            if not data:
                break

            message = data.decode("utf-8", errors="replace")
            reply = message.upper()
            print(f"    Received from {addr[0]}: {message!r} -> sending {reply!r}")

            conn.sendall(reply.encode("utf-8"))
    print(f"[-] Client {addr[0]}:{addr[1]} disconnected")


def main():
    port = get_port()

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server_socket.bind((HOST, port))
    except OSError as e:
        print(f"Error: could not bind to port {port} ({e}). Try a different port.")
        return

    server_socket.listen(5)
    server_socket.settimeout(1.0)

    print(f"Echo server listening on port {port}. Press Ctrl+C to stop.")
    try:
        while True:
            try:
                conn, addr = server_socket.accept()
            except socket.timeout:
                continue
            conn.settimeout(None)
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
    except KeyboardInterrupt:
        print("\nShutting down server.")
    finally:
        server_socket.close()


if __name__ == "__main__":
    main()