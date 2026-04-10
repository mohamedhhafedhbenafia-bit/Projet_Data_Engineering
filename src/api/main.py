from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel


APP_ROOT = Path(__file__).resolve().parents[2]
DB_PATH = Path(os.getenv("DATAMART_DB", APP_ROOT / "datamart" / "flight_delay_marts.sqlite"))
JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-production")
JWT_ALGORITHM = os.getenv("JWT_ALGORITHM", "HS256")
TOKEN_EXPIRE_MINUTES = int(os.getenv("TOKEN_EXPIRE_MINUTES", "60"))

app = FastAPI(title="Denver Flight Delay API", version="1.0.0")
security = HTTPBearer()


class LoginRequest(BaseModel):
    username: str
    password: str


def b64url_encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("utf-8")


def b64url_decode(value: str) -> bytes:
    padding = "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(value + padding)


def create_token(username: str) -> str:
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": username,
        "exp": int((datetime.now(timezone.utc) + timedelta(minutes=TOKEN_EXPIRE_MINUTES)).timestamp()),
    }
    header_part = b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    payload_part = b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{header_part}.{payload_part}".encode("utf-8")
    signature = hmac.new(JWT_SECRET.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_part}.{payload_part}.{b64url_encode(signature)}"


def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)) -> str:
    try:
        header_part, payload_part, signature_part = credentials.credentials.split(".")
        signing_input = f"{header_part}.{payload_part}".encode("utf-8")
        expected_signature = b64url_encode(
            hmac.new(JWT_SECRET.encode("utf-8"), signing_input, hashlib.sha256).digest()
        )
        if not hmac.compare_digest(signature_part, expected_signature):
            raise ValueError("Invalid signature")
        payload = json.loads(b64url_decode(payload_part))
        if int(payload["exp"]) < int(datetime.now(timezone.utc).timestamp()):
            raise ValueError("Expired token")
        return str(payload["sub"])
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token") from exc


def fetch_table(table_name: str, page: int, page_size: int) -> dict:
    offset = (page - 1) * page_size
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        table_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?",
            (table_name,),
        ).fetchone()
        if not table_exists:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Unknown datamart")
        total = conn.execute(f"SELECT COUNT(*) AS total FROM {table_name}").fetchone()["total"]
        rows = conn.execute(
            f"SELECT * FROM {table_name} LIMIT ? OFFSET ?",
            (page_size, offset),
        ).fetchall()
    return {
        "table": table_name,
        "page": page,
        "page_size": page_size,
        "total_rows": total,
        "items": [dict(row) for row in rows],
    }


@app.get("/health")
def healthcheck() -> dict:
    return {"status": "ok", "database": str(DB_PATH)}


@app.post("/token")
def login(payload: LoginRequest) -> dict:
    if payload.username != "admin" or payload.password != "admin123":
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Bad credentials")
    return {"access_token": create_token(payload.username), "token_type": "bearer"}


@app.get("/datamarts")
def list_datamarts(_: str = Depends(verify_token)) -> dict:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()
    return {"tables": [row[0] for row in rows]}


@app.get("/datamarts/{table_name}")
def get_datamart(
    table_name: str,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=200),
    _: str = Depends(verify_token),
) -> dict:
    return fetch_table(table_name, page, page_size)
