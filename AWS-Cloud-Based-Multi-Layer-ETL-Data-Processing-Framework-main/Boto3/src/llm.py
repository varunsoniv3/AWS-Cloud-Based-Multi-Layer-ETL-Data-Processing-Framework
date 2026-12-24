import os
import json
from openai import OpenAI

BASE_URL = "https://api.euron.one/api/v1/euri"
MODEL = os.getenv("LLM_MODEL", "gemini-2.5-flash")


def ask_llm(system, user):
    """Send a prompt to the AI. Returns a Python dict, or None if anything fails."""
    try:
        api_key = os.getenv("EURI_API_KEY")
        if not api_key:
            print("[LLM] No EURI_API_KEY - skipping AI step.")
            return None

        client = OpenAI(api_key=api_key, base_url=BASE_URL)

        reply = client.chat.completions.create(
            model=MODEL,
            temperature=0,
            messages=[
                {"role": "system", "content": system + " Reply with a single JSON object only."},
                {"role": "user", "content": user},
            ],
        )
        text = reply.choices[0].message.content

        # Some models return a list of text pieces instead of one string
        if isinstance(text, list):
            text = "".join(part.get("text", "") for part in text)

        # Keep only the part from the first { to the last }
        start, end = text.find("{"), text.rfind("}")
        return json.loads(text[start:end + 1])

    except Exception as error:
        print(f"[LLM] AI step skipped: {error}")
        print("[LLM] Underlying cause:", repr(error.__cause__))
        return None