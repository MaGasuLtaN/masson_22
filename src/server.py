from __future__ import annotations
from datetime import datetime
import socket
import threading
from typing import Dict, Tuple

from src.config import BUFFER_SIZE, ENCODING, HISTORY_FILE, HOST, MAX_CLIENTS, PORT, PROJECT_NAME
from src.history import HistoryManager


class ChatServer:
    def __init__(self, host: str = HOST, port: int = PORT, max_clients: int = MAX_CLIENTS) -> None:
        self.host = host
        self.port = port
        self.max_clients = max_clients
        self.server_socket: socket.socket | None = None
        self.clients: Dict[socket.socket, Tuple[str, str]] = {}
        self.clients_lock = threading.Lock()
        self.history_lock = threading.Lock()
        self.connection_semaphore = threading.Semaphore(max_clients)
        self.history_manager = HistoryManager(HISTORY_FILE, self.history_lock)
        self.stop_event = threading.Event()

    def start(self) -> None:
        self.history_manager.ensure_file()
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.settimeout(1.0)

        try:
            self.server_socket.bind((self.host, self.port))
            self.server_socket.listen(self.max_clients)
            print(f"[{PROJECT_NAME}] Сервер запущен на {self.host}:{self.port} (лимит: {self.max_clients})")

            while not self.stop_event.is_set():
                try:
                    client_socket, client_addr = self.server_socket.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break

                if not self.connection_semaphore.acquire(blocking=False):
                    self._send_safe(client_socket, "ERR|Сервер перегружен: достигнут лимит 5 клиентов.\n")
                    client_socket.close()
                    continue

                thread = threading.Thread(
                    target=self.handle_client,
                    args=(client_socket, client_addr[0]),
                    daemon=True,
                )
                thread.start()
        finally:
            self.shutdown()

    def _send_safe(self, client_socket: socket.socket, payload: str) -> None:
        try:
            client_socket.sendall(payload.encode(ENCODING))
        except (ConnectionResetError, BrokenPipeError, OSError):
            pass

    def broadcast_message(self, sender_socket: socket.socket, payload: str) -> None:
        disconnected: list[socket.socket] = []
        with self.clients_lock:
            targets = list(self.clients.keys())

        for sock in targets:
            if sock is sender_socket:
                continue
            try:
                sock.sendall(payload.encode(ENCODING))
            except (ConnectionResetError, BrokenPipeError, OSError):
                disconnected.append(sock)

        for sock in disconnected:
            self._remove_client(sock)

    def _remove_client(self, client_socket: socket.socket) -> None:
        with self.clients_lock:
            removed = self.clients.pop(client_socket, None)
        if removed is not None:
            client_ip, client_name = removed
            print(f"[-] Отключён {client_name} ({client_ip})")
        try:
            client_socket.close()
        except OSError:
            pass

    def handle_client(self, client_socket: socket.socket, client_ip: str) -> None:
        client_socket.settimeout(None)
        buffer = ""
        client_name = ""

        try:
            # Авторизация: первая строка от клиента — имя
            while not client_name:
                raw = client_socket.recv(BUFFER_SIZE)
                if not raw:
                    return
                buffer += raw.decode(ENCODING, errors="replace")
                if "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    candidate = line.strip()
                    if not candidate:
                        self._send_safe(client_socket, "ERR|Имя не может быть пустым.\n")
                        continue
                    client_name = candidate

            with self.clients_lock:
                self.clients[client_socket] = (client_ip, client_name)

            print(f"[+] Подключён {client_name} ({client_ip})")
            self._send_safe(client_socket, f"OK|Добро пожаловать, {client_name}!\n")

            # Отправка истории новому клиенту
            try:
                history_lines = self.history_manager.load_history()
                for h_line in history_lines:
                    self._send_safe(client_socket, f"HIST|{h_line}\n")
            except RuntimeError as exc:
                self._send_safe(client_socket, f"ERR|{exc}\n")

            # Основной цикл сообщений
            while not self.stop_event.is_set():
                raw = client_socket.recv(BUFFER_SIZE)
                if not raw:
                    break
                buffer += raw.decode(ENCODING, errors="replace")

                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    message_text = line.strip()

                    if message_text == "/exit":
                        self._send_safe(client_socket, "BYE|Отключение выполнено.\n")
                        return

                    if not message_text:
                        self._send_safe(client_socket, "ERR|Сообщение не может быть пустым.\n")
                        continue

                    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    try:
                        self.history_manager.save_history(client_ip, client_name, message_text, timestamp)
                    except RuntimeError as exc:
                        self._send_safe(client_socket, f"ERR|{exc}\n")

                    payload = f"MSG|{timestamp}|{client_ip}|{client_name}|{message_text}\n"
                    self.broadcast_message(client_socket, payload)

        except (ConnectionResetError, ConnectionAbortedError, OSError) as exc:
            print(f"[!] Ошибка сокета у клиента {client_ip}: {exc}")
        finally:
            self._remove_client(client_socket)
            self.connection_semaphore.release()

    def shutdown(self) -> None:
        self.stop_event.set()
        with self.clients_lock:
            sockets = list(self.clients.keys())
            self.clients.clear()
        for sock in sockets:
            try:
                sock.close()
            except OSError:
                pass
        if self.server_socket is not None:
            try:
                self.server_socket.close()
            except OSError:
                pass
        print(f"[{PROJECT_NAME}] Сервер остановлен.")


def main() -> None:
    server = ChatServer()
    try:
        server.start()
    except KeyboardInterrupt:
        print("\nОстановка по Ctrl+C...")
        server.shutdown()


if __name__ == "__main__":
    main()
