from pathlib import Path

PROJECT_NAME = "Masson_22"
HOST = "127.0.0.1"
PORT = 5000
MAX_CLIENTS = 5
ENCODING = "utf-8"
BUFFER_SIZE = 4096
HISTORY_FILE = Path(__file__).resolve().parent.parent / "historymessage.txt"
