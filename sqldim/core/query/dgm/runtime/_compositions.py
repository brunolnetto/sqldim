"""The words that join two questions into one (§11.4, D71).

"Sold and also returned" asks two things.  The compositional agent quotes the
words that say so, and code checks that they can join two questions.  Without
them the agent has only its impression, and a composed question is refused.

The words are English.  Others are trusted if the agent quotes them again.
"""

from __future__ import annotations

import re

__all__ = ["join_questions"]

_JOINING = re.compile(
    r"\b(?:and|or|but|also|both|either|neither|nor|then|afterwards|those|them|while"
    r"|whereas|except|minus|plus|besides|alongside|together|beside|side by side"
    r"|along with|as well as|compar\w+|versus|vs|against)\b"
)


def join_questions(words: str) -> bool:
    """Whether *words* hold one that can join two questions."""
    return bool(_JOINING.search(words.casefold()))
