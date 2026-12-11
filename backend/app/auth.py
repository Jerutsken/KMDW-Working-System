from fastapi import Depends, HTTPException, Header
import httpx
from .config import settings

async def current_user(authorization: str | None = Header(default=None)):
    if not settings.auth_required:
        return {"id":"local-development","app_metadata":{"role":"admin"},"local_auth":True}
    if not settings.supabase_url or not settings.supabase_anon_key:
        raise HTTPException(503,"Supabase Auth is not configured")
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(401,"Bearer access token required")
    token=authorization.split(" ",1)[1]
    async with httpx.AsyncClient(timeout=10) as client:
        r=await client.get(settings.supabase_url+"/auth/v1/user",headers={"apikey":settings.supabase_anon_key,"Authorization":"Bearer "+token})
    if r.status_code != 200:
        raise HTTPException(401,"Supabase access token is invalid or expired")
    return r.json()

async def require_operator(user=Depends(current_user)):
    if user.get("local_auth"):
        return user
    role=(user.get("app_metadata") or {}).get("role")
    if role not in {"admin","operator","data_engineer"}:
        raise HTTPException(403,"Operator role required (app_metadata.role)")
    return user
