import json
import time
import uuid
import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
from auth import SERVERS
from common import GATEWAY, env

cache = {}


def headers(token, trace=None):
    h = {"Authorization": "Bearer " + env("MODEL_KEY")}
    for name in set(SERVERS.values()):
        h[f"x-mcp-{name}-authorization"] = "Bearer " + token
    if trace:
        h["traceparent"] = f"00-{trace}-{uuid.uuid4().hex[:16]}-01"
    return h


async def mcp_call(tool, args, token, role, trace=None):
    async with streamablehttp_client(GATEWAY + "/mcp", headers=headers(token, trace)) as (reader, writer, _):
        async with ClientSession(reader, writer) as session:
            await session.initialize()
            if role not in cache or time.monotonic() > cache[role][0]:
                listed = (await session.list_tools()).tools
                mapping = {short: item.name for short in SERVERS for item in listed
                           if item.name == short or item.name.endswith(("-" + short, "_" + short, "." + short))}
                if not mapping:
                    raise RuntimeError("Gateway chưa công bố công cụ")
                cache[role] = time.monotonic() + 300, mapping
            name = cache[role][1][tool]
            result = await session.call_tool(name, args)
            if result.isError:
                raise ValueError("Công cụ từ chối hoặc dữ liệu không hợp lệ")
            return result.structuredContent or json.loads(result.content[0].text)


async def complete(prompt, trace=None):
    async with httpx.AsyncClient(timeout=80) as client:
        h = {"Authorization": "Bearer " + env("MODEL_KEY")}
        if trace:
            h["traceparent"] = f"00-{trace}-{uuid.uuid4().hex[:16]}-01"
        res = await client.post(GATEWAY + "/v1/chat/completions", headers=h,
            json={"model": "llm", "temperature": 0, "messages": [{"role": "user", "content": prompt}],
                  "max_tokens": 1200})
        return res.raise_for_status().json()["choices"][0]["message"]["content"]
