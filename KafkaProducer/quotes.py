import json
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests
from kafka import KafkaProducer


# ═══════════════════════════════════════════════════════════════════
#  Конфигурация
# ═══════════════════════════════════════════════════════════════════
TOKEN_FILE = Path(__file__).parent / "token.txt"
TOKEN_URL = "https://be.broker.ru/trade-api-keycloak/realms/tradeapi/protocol/openid-connect/token"
API_URL = "https://be.broker.ru/trade-api-market-data-connector/api/v1/quotes"
TOPIC = "quotes"
CLIENT_ID = "trade-api-read"

INSTRUMENTS = [
    {"ticker": "SBER", "classCode": "TQBR"},
    {"ticker": "GAZP", "classCode": "TQBR"},
]


# ═══════════════════════════════════════════════════════════════════
#  Загрузка refresh_token (с .strip()!)
# ═══════════════════════════════════════════════════════════════════
try:
    REFRESH_TOKEN = TOKEN_FILE.read_text(encoding="utf-8").strip()
except FileNotFoundError:
    raise SystemExit(f"❌ Файл с токеном не найден: {TOKEN_FILE}")

if not REFRESH_TOKEN:
    raise SystemExit(f"❌ Файл пустой: {TOKEN_FILE}")


# ═══════════════════════════════════════════════════════════════════
#  TokenManager — обновляет access_token до истечения
# ═══════════════════════════════════════════════════════════════════
class TokenManager:
    def __init__(self, refresh_token: str, client_id: str):
        self.refresh_token = refresh_token
        self.client_id = client_id
        self.access_token: str | None = None
        self.expires_at: datetime | None = None

    def refresh(self) -> None:
        payload = {
            "client_id": self.client_id,
            "refresh_token": self.refresh_token,
            "grant_type": "refresh_token",
        }
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
        }
        resp = requests.post(TOKEN_URL, headers=headers, data=payload, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        self.access_token = data["access_token"]              # ← явный ключ
        self.expires_at = datetime.now(timezone.utc) + timedelta(seconds=data["expires_in"])
        print(f"[{datetime.now()}] access_token обновлён, действует до {self.expires_at}")

    def get(self) -> str:
        if (
            self.access_token is None
            or self.expires_at is None
            or datetime.now(timezone.utc) >= self.expires_at - timedelta(minutes=5)
        ):
            self.refresh()
        return self.access_token


token_manager = TokenManager(REFRESH_TOKEN, CLIENT_ID)


# ═══════════════════════════════════════════════════════════════════
#  Kafka producer (с ретраем на случай, если Kafka ещё не поднялась)
# ═══════════════════════════════════════════════════════════════════
producer = None
while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        print("✅ Kafka producer создан")
    except Exception as e:
        print(f"⚠️ Kafka недоступна ({e}), повтор через 5 секунд...")
        time.sleep(5)


# ═══════════════════════════════════════════════════════════════════
#  Основной цикл
# ═══════════════════════════════════════════════════════════════════
while True:
    try:
        access_token = token_manager.get()

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

        resp = requests.post(
            API_URL,
            headers=headers,
            json={"instruments": INSTRUMENTS},
            timeout=10,
        )

        # Если токен протух раньше времени — обновляем и пропускаем итерацию
        if resp.status_code == 401:
            print("🔑 401 Unauthorized — принудительное обновление токена")
            token_manager.refresh()
            continue

        resp.raise_for_status()
        records = resp.json().get("records", [])

        sent = 0
        for r in records:
            # Пропускаем «битые» записи, чтобы не ронять весь батч
            if not r.get("ticker") or not r.get("dateTime"):
                continue

            message = {
                "ticker": r["ticker"],
                "class_code": r.get("classCode"),
                "event_time": r["dateTime"],
                "bid": r.get("bid"),
                "offer": r.get("offer"),
                "last": r.get("last"),
                "change": r.get("change"),
                "change_rate": r.get("changeRate"),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }
            producer.send(TOPIC, value=message)
            sent += 1

        producer.flush()
        print(f"[{datetime.now()}] sent {sent} quotes")

    except Exception as e:
        print(f"[{datetime.now()}] error: {e}")

    time.sleep(5)
