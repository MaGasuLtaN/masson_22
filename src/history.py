from __future__ import annotations
from pathlib import Path
from typing import List
import threading


class HistoryManager:
    """Потокобезопасная работа с файлом истории переписки."""

    def __init__(self, history_file: Path, lock: threading.Lock | None = None) -> None:
        self.history_file = history_file
        self._lock = lock or threading.Lock()

    def ensure_file(self) -> None:
        with self._lock:
            try:
                self.history_file.parent.mkdir(parents=True, exist_ok=True)
                if not self.history_file.exists():
                    self.history_file.touch()
            except OSError as exc:
                raise RuntimeError(f"Не удалось подготовить файл истории: {exc}") from exc

    @staticmethod
    def _sanitize_field(value: str) -> str:
        return value.replace("\r", " ").replace("\n", " ").replace(":", ";").strip()

    def save_history(self, client_ip: str, client_name: str, message_text: str, timestamp: str) -> None:
        safe_ip = self._sanitize_field(client_ip)
        safe_name = self._sanitize_field(client_name)
        safe_text = self._sanitize_field(message_text)
        safe_time = self._sanitize_field(timestamp)
        line = f"{safe_ip}:{safe_name}:{safe_text}:{safe_time}\n"

        with self._lock:
            try:
                with self.history_file.open("a", encoding="utf-8") as file:
                    file.write(line)
            except PermissionError as exc:
                raise RuntimeError("Нет прав на запись в historymessage.txt") from exc
            except OSError as exc:
                raise RuntimeError(f"Ошибка записи в historymessage.txt: {exc}") from exc

    def load_history(self) -> List[str]:
        with self._lock:
            if not self.history_file.exists():
                return []
            try:
                lines = self.history_file.read_text(encoding="utf-8").splitlines()
            except PermissionError as exc:
                raise RuntimeError("Нет прав на чтение historymessage.txt") from exc
            except OSError as exc:
                raise RuntimeError(f"Ошибка чтения historymessage.txt: {exc}") from exc

        valid_lines: List[str] = []
        for raw_line in lines:
            if not raw_line.strip():
                continue
            parts = raw_line.split(":")
            if len(parts) < 4:
                continue
            valid_lines.append(raw_line)
        return valid_lines
