"""TCP server for the distributed IoT system (built on the Assignment 6 echo server).

Same skeleton as before - prompt for a port, bind, listen, one thread per client - but
instead of echoing upper-case text it answers the three supported IoT queries with the
distributed query engine (local DB + teammate's DB when history is missing).

Usage:  python server.py [--config config.json] [--port N]
"""
import argparse
import json
import logging
import socket
import threading

from config import load_config, require_env
from db import Source
from engine import IncompleteDataError, QueryEngine
from protocol import REJECT_MESSAGE, match_query
from registry import build_registry

BUFFER_SIZE = 4096
HOST = "0.0.0.0"
log = logging.getLogger("server")


def get_port():
    while True:
        text = input("Enter the port number for the server to listen on: ").strip()
        if text.isdigit() and 1 <= int(text) <= 65535:
            return int(text)
        print("Error: port must be a whole number between 1 and 65535.\n")


def process_request(engine, line: bytes) -> dict:
    """Turn one request line into a response dict. Pure function: easy to unit-test."""
    reject = {"ok": False, "text": REJECT_MESSAGE}
    try:
        query = json.loads(line.decode("utf-8")).get("query", "")
    except (ValueError, AttributeError):
        return reject
    qid = match_query(query)                 # the server re-validates what the client sent
    if qid is None:
        return reject
    try:
        log.info("running %s", qid)
        return {"ok": True, "text": engine.run(qid)}
    except IncompleteDataError as exc:
        log.warning("incomplete data: %s", exc)
        return {"ok": False, "text": f"Could not produce a complete answer: {exc}"}
    except LookupError as exc:
        return {"ok": False, "text": str(exc)}
    except Exception:                        # noqa: BLE001
        log.exception("query failed")
        return {"ok": False, "text": "Internal server error while processing the query."}


def read_lines(conn):
    """Yield complete newline-terminated messages from the socket.

    TCP is a byte stream: one recv() may hold half a message or several. So we buffer
    bytes and split on '\\n' (the message delimiter of our protocol).
    """
    buf = b""
    while True:
        try:
            data = conn.recv(BUFFER_SIZE)
        except (ConnectionResetError, ConnectionAbortedError):
            return
        if not data:
            return
        buf += data
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if line.strip():
                yield line


def handle_client(conn, addr, engine):
    print(f"[+] Connected to client {addr[0]}:{addr[1]}")
    with conn:
        for line in read_lines(conn):
            print(f"    Received from {addr[0]}: {line.decode('utf-8', errors='replace')}")
            response = process_request(engine, line)
            try:
                conn.sendall((json.dumps(response) + "\n").encode("utf-8"))
            except OSError:
                break
    print(f"[-] Client {addr[0]}:{addr[1]} disconnected")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    ap.add_argument("--port", type=int, default=None, help="skip the port prompt")
    args = ap.parse_args()

    port = args.port or get_port()
    cfg = load_config(args.config)

    local = Source("local-db", require_env("LOCAL_DB_URL"), cfg["db"])
    peer = Source("peer-db", require_env("PEER_DB_URL"), {**cfg["db"], **cfg.get("peer_db", {})})
    registry = build_registry(cfg, local, peer)
    print("\nDevice registry (from DataNiz metadata + sharing start):")
    print(registry.table(), "\n")
    engine = QueryEngine(cfg, registry, local, peer)

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server_socket.bind((HOST, port))
    except OSError as e:
        print(f"Error: could not bind to port {port} ({e}). Try a different port.")
        return

    server_socket.listen(5)
    server_socket.settimeout(1.0)

    print(f"IoT query server listening on port {port}. Press Ctrl+C to stop.")
    try:
        while True:
            try:
                conn, addr = server_socket.accept()
            except socket.timeout:
                continue
            conn.settimeout(None)
            threading.Thread(target=handle_client, args=(conn, addr, engine), daemon=True).start()
    except KeyboardInterrupt:
        print("\nShutting down server.")
    finally:
        server_socket.close()


if __name__ == "__main__":
    main()
