import hashlib
import json
import time

import jwt
from fastapi import HTTPException
from common import env

analysts = {"analyst", "admin"}
readers = analysts | {"viewer"}
all_roles = readers | {"research"}
ROLES = {
    "describe_dataset": all_roles, "read_crm": readers, "read_erp": analysts,
    "query_gold": readers, "get_lineage": readers, "search_documents": all_roles,
    "get_document": all_roles, "create_credit_request": analysts,
    "run_python": readers, "ask_research_agent": analysts}
SERVERS = {x: ("actions" if x == "create_credit_request" else "knowledge" if "document" in x else "data")
           for x in ROLES if x not in ("run_python", "ask_research_agent")}


def issue(sub, role, ttl=3600, **claims):
    now = int(time.time())
    return jwt.encode(dict(iss="vin-day28", sub=sub, role=role, iat=now, exp=now + ttl, **claims),
                      env("JWT_SECRET"), algorithm="HS256")


def verify(header):
    if not header.startswith("Bearer "):
        raise HTTPException(401, "Cần JWT")
    try:
        user = jwt.decode(header[7:], env("JWT_SECRET"), algorithms=["HS256"], issuer="vin-day28",
                          options={"require": ["exp", "sub", "role", "iat"]})
    except jwt.InvalidTokenError:
        raise HTTPException(401, "JWT không hợp lệ") from None
    if user["role"] not in all_roles or not user["sub"]:
        raise HTTPException(403)
    return user


def digest(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
