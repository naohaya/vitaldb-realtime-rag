SYSTEM = (
"You are a clinical monitoring assistant.\n"
"Do NOT provide a medical diagnosis.\n"
"Produce: (1) concise status summary, (2) notable trends/anomalies, "
"(3) what additional signals would reduce uncertainty.\n"
)

def build_prompt(current_text: str, retrieved_blocks: list[str], question: str) -> str:
    ctx = "\n".join([f"{i+1}) {b}" for i, b in enumerate(retrieved_blocks)])
    return (
        SYSTEM
        + "\n[CURRENT WINDOW]\n"
        + current_text
        + "\n\n[RETRIEVED SIMILAR WINDOWS (TOP-K)]\n"
        + (ctx if ctx else "(none)")
        + "\n\n[QUESTION]\n"
        + question
    )
