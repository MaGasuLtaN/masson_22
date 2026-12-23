from __future__ import annotations
from datetime import datetime
import socket
import threading

from src.config import BUFFER_SIZE, ENCODING, HOST, PORT, PROJECT_NAME


class ChatClient:
    def __init__(self, host: str = HOST, port: int = PORT) -> None:
        self.host = host
        self.port = port
        self.sock: socket.socket | None = None
        self.stop_event = threading.Event()

    def _receive_loop(self) -> None:
        buffer = ""
        assert self.sock is not None
        local_ip = self.sock.getsockname()[0]

        try:
            while not self.stop_event.is_set():
                raw = self.sock.recv(BUFFER_SIZE)
                if not raw:
                    print("\n[!] Соединение с сервером закрыто.")
                    self.stop_event.set()
                    break

                buffer += raw.decode(ENCODING, errors="replace")
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    self._handle_server_line(line.strip(), local_ip)
        except (ConnectionResetError, ConnectionAbortedError, OSError) as exc:
            if not self.stop_event.is_set():
                print(f"\n[!] Потеряно соединение с сервером: {exc}")
                self.stop_event.set()

    @staticmethod
    def _handle_server_line(line: str, local_ip: str) -> None:
        if not line:
            return
        parts = line.split("|")
        kind = parts[0]

        if kind == "HIST" and len(parts) >= 2:
            print(f"[история] {parts[1]}")
        elif kind == "MSG" and len(parts) >= 5:
            _, _sent_time, sender_ip, sender_name, text = parts[0], parts[1], parts[2], parts[3], "|".join(parts[4:])
            recv_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            # Формат по критериям: Время получения: IP получателя: имя: сообщение
            print(f"{recv_time}: {local_ip}: {sender_name}: {text}")
        elif kind == "OK" and len(parts) >= 2:
            print(f"[OK] {parts[1]}")
        elif kind == "ERR" and len(parts) >= 2:
            print(f"[Ошибка] {parts[1]}")
        elif kind == "BYE":
            print("[INFO] Вы вышли из чата.")

    def start(self) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self.sock.connect((self.host, self.port))
        except OSError as exc:
            print(f"[{PROJECT_NAME}] Не удалось подключиться к {self.host}:{self.port}: {exc}")
            return

        receiver = threading.Thread(target=self._receive_loop, daemon=True)
        receiver.start()

        try:
            # Авторизация
            while not self.stop_event.is_set():
                client_name = input("Введите ваше имя: ").strip()
                if not client_name:
                    print("Имя не может быть пустым.")
                    continue
                self.sock.sendall(f"{client_name}\n".encode(ENCODING))
                break

            print("Введите сообщение или /exit для выхода.")
            while not self.stop_event.is_set():
                message_text = input("> ").strip()
                if not message_text:
                    print("Сообщение не может быть пустым.")
                    continue

                self.sock.sendall(f"{message_text}\n".encode(ENCODING))
                if message_text == "/exit":
                    self.stop_event.set()
                    break
        except (KeyboardInterrupt, EOFError):
            print("\nЗавершение работы клиента...")
            self.stop_event.set()
            try:
                if self.sock:
                    self.sock.sendall(b"/exit\n")
            except OSError:
                pass
        finally:
            self.stop_event.set()
            if self.sock is not None:
                try:
                    self.sock.close()
                except OSError:
                    pass
            receiver.join(timeout=1.5)


def main() -> None:
    client = ChatClient()
    client.start()


if __name__ == "__main__":
    main()
