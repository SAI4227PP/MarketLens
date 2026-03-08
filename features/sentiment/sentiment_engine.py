from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable


@dataclass(frozen=True)
class SentimentSignal:
    score: float
    confidence: float


class SentimentEngine:
    """Lightweight lexicon-based sentiment engine for market headlines."""

    POSITIVE = {
        "beat",
        "upgrade",
        "growth",
        "surge",
        "strong",
        "outperform",
        "bullish",
    }
    NEGATIVE = {
        "miss",
        "downgrade",
        "decline",
        "drop",
        "weak",
        "underperform",
        "bearish",
    }

    def score_headline(self, text: str) -> SentimentSignal:
        tokens = [t.strip(".,:;!?()[]{}\"'").lower() for t in text.split() if t.strip()]
        if not tokens:
            return SentimentSignal(score=0.0, confidence=0.0)

        pos = sum(1 for t in tokens if t in self.POSITIVE)
        neg = sum(1 for t in tokens if t in self.NEGATIVE)
        raw = pos - neg
        score = max(-1.0, min(1.0, raw / max(1, len(tokens) // 3)))
        confidence = min(1.0, (pos + neg) / max(1, len(tokens) * 0.4))

        return SentimentSignal(score=score, confidence=confidence)

    def aggregate(self, headlines: Iterable[str]) -> SentimentSignal:
        scored = [self.score_headline(h) for h in headlines]
        if not scored:
            return SentimentSignal(score=0.0, confidence=0.0)

        mean_score = sum(s.score for s in scored) / len(scored)
        mean_conf = sum(s.confidence for s in scored) / len(scored)
        return SentimentSignal(score=mean_score, confidence=mean_conf)
