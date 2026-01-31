import os
from fastapi import FastAPI
from pydantic import BaseModel, Field
from rag import generate_prompt

TOPK = int(os.getenv("TOPK", "5"))

app = FastAPI(title="VitalDB Realtime RAG Prompt API")

class WindowIn(BaseModel):
    caseid: int
    window: dict
    stats: dict
    quality: dict = Field(default_factory=dict)
    n: int = 0

class PromptReq(BaseModel):
    window: WindowIn
    question: str = "Generate a brief non-diagnostic status report and what to watch next in the next 2 minutes."
    topk: int = TOPK

@app.post("/prompt")
async def prompt(req: PromptReq):
    return await generate_prompt(req.window.model_dump(), req.topk, req.question)

@app.get("/health")
def health():
    return {"ok": True}
