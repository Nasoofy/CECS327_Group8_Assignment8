"""Wire protocol shared by client and server.

Transport: TCP, one JSON object per line (newline-delimited).
  request : {"query": "<text>"}
  response: {"ok": true|false, "text": "<message to display>"}
"""
import re

REJECT_MESSAGE = "Sorry, this query cannot be processed. Please try one of the supported queries."

# Exact queries from the assignment. Q1 appears with both "hours" (as printed in the
# assignment) and "hour" so a copy/paste of either spelling works.
QUERIES = {
    "Q1": [
        "What is the average moisture inside our kitchen fridges in the past hours, week and month?",
        "What is the average moisture inside our kitchen fridges in the past hour, week and month?",
    ],
    "Q2": [
        "What is the average water consumption per cycle across our smart dishwashers "
        "in the past hour, week and month?",
    ],
    "Q3": [
        "Which house consumed more electricity in the past 24 hours, and by how much?",
    ],
}

SUPPORTED_QUERIES = [variants[0] for variants in QUERIES.values()]


def normalize(text: str) -> str:
    t = text.replace("\u2019", "'").strip().lower()
    t = re.sub(r"\s+", " ", t)
    return t.rstrip("?.! ")


_LOOKUP = {normalize(v): qid for qid, variants in QUERIES.items() for v in variants}


def match_query(text: str):
    """Return 'Q1' | 'Q2' | 'Q3', or None when the text is not a supported query."""
    return _LOOKUP.get(normalize(text or ""))
