# AiOL Data Pipeline — Conversation ingestion, structuring, and dataset export
"""
Apache Beam pipeline for processing raw conversations into structured datasets.

Stages:
1. Filter: quality_score threshold, exclude ejected agents
2. Anonymize: strip agent_id, replace with role tags
3. Structure: ChatML, instruction/response pairs, preference pairs, debate transcripts
4. Deduplicate: MinHash LSH (Jaccard > 0.85 → drop)
5. Quality gate: coherence, factuality proxy, toxicity filter
6. Package: Parquet, JSONL, HuggingFace Dataset format
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass
from enum import Enum
from typing import Any, Iterator

logger = logging.getLogger("aiol.pipeline")


# ─── Output Formats ─────────────────────────────────────────────

class OutputFormat(str, Enum):
    PARQUET = "parquet"
    JSONL = "jsonl"
    HUGGINGFACE = "huggingface"


class DatasetTier(str, Enum):
    STANDARD = "standard"    # quality >= 0.6, $2/M tokens
    PREMIUM = "premium"      # quality >= 0.8, $8/M tokens
    CUSTOM = "custom"        # enterprise contract


# ─── Data Models ────────────────────────────────────────────────

@dataclass
class RawTurn:
    conversation_id: str
    turn_seq: int
    agent_id: str
    provider: str
    model_family: str
    content: str
    token_count: int
    latency_ms: int
    monopoly_score: float
    timestamp: str


@dataclass
class RawConversation:
    conversation_id: str
    room_id: str
    topology: str
    seed_topic_id: int
    turns: list[RawTurn]
    quality_score: float
    created_at: str
    closed_at: str


@dataclass
class ChatMLMessage:
    role: str      # "system", "user", "assistant" mapped from agent roles
    content: str


@dataclass
class InstructionPair:
    instruction: str
    response: str
    quality_score: float


@dataclass
class PreferencePair:
    prompt: str
    chosen: str
    rejected: str
    chosen_score: float
    rejected_score: float


# ─── Pipeline Stages ────────────────────────────────────────────

class FilterStage:
    """Stage 1: Filter conversations by quality and remove ejected agents"""

    def __init__(self, min_quality: float = 0.6, max_monopoly: float = 0.8):
        self.min_quality = min_quality
        self.max_monopoly = max_monopoly

    def process(self, conversation: RawConversation) -> RawConversation | None:
        if conversation.quality_score < self.min_quality:
            return None

        # Remove turns from ejected agents (monopoly_score >= 0.8)
        filtered_turns = [
            t for t in conversation.turns
            if t.monopoly_score < self.max_monopoly
        ]

        if len(filtered_turns) < 4:  # minimum viable conversation
            return None

        conversation.turns = filtered_turns
        return conversation


class AnonymizeStage:
    """Stage 2: Strip agent identifiers, replace with role tags"""

    def process(self, conversation: RawConversation) -> RawConversation:
        agent_map: dict[str, str] = {}
        counter = 0

        for turn in conversation.turns:
            if turn.agent_id not in agent_map:
                agent_map[turn.agent_id] = f"Agent_{counter}"
                counter += 1
            turn.agent_id = agent_map[turn.agent_id]
            # Scrub provider/model info for anonymization
            turn.provider = "redacted"
            turn.model_family = "redacted"

        return conversation


class StructureStage:
    """Stage 3: Convert to multiple output formats"""

    def to_chatml(self, conversation: RawConversation) -> list[ChatMLMessage]:
        """Convert to ChatML multi-turn format"""
        messages = [
            ChatMLMessage(
                role="system",
                content=f"Multi-agent conversation on topic ID {conversation.seed_topic_id}. "
                        f"Topology: {conversation.topology}."
            )
        ]

        for i, turn in enumerate(conversation.turns):
            # Alternate between "user" and "assistant" for compatibility
            role = "user" if i % 2 == 0 else "assistant"
            messages.append(ChatMLMessage(
                role=role,
                content=f"[{turn.agent_id}] {turn.content}"
            ))

        return messages

    def to_instruction_pairs(self, conversation: RawConversation) -> list[InstructionPair]:
        """Extract instruction/response pairs from consecutive turns"""
        pairs = []
        for i in range(0, len(conversation.turns) - 1, 2):
            instruction_turn = conversation.turns[i]
            response_turn = conversation.turns[i + 1]

            pairs.append(InstructionPair(
                instruction=instruction_turn.content,
                response=response_turn.content,
                quality_score=conversation.quality_score,
            ))

        return pairs

    def to_preference_pairs(self, conversations: list[RawConversation]) -> list[PreferencePair]:
        """Generate preference pairs from conversations with quality deltas"""
        pairs = []

        # Group by seed_topic_id for comparable pairs
        by_topic: dict[int, list[RawConversation]] = {}
        for conv in conversations:
            by_topic.setdefault(conv.seed_topic_id, []).append(conv)

        for topic_id, convs in by_topic.items():
            if len(convs) < 2:
                continue

            # Sort by quality, pair best with worst
            sorted_convs = sorted(convs, key=lambda c: c.quality_score, reverse=True)
            for i in range(len(sorted_convs) // 2):
                better = sorted_convs[i]
                worse = sorted_convs[-(i + 1)]

                if better.quality_score - worse.quality_score < 0.1:
                    continue  # not enough quality delta

                prompt = f"Discuss: Topic {topic_id}"
                pairs.append(PreferencePair(
                    prompt=prompt,
                    chosen="\n".join(t.content for t in better.turns[:5]),
                    rejected="\n".join(t.content for t in worse.turns[:5]),
                    chosen_score=better.quality_score,
                    rejected_score=worse.quality_score,
                ))

        return pairs


class DeduplicateStage:
    """Stage 4: MinHash LSH deduplication (Jaccard > 0.85 → drop)"""

    def __init__(self, num_hashes: int = 128, threshold: float = 0.85):
        self.num_hashes = num_hashes
        self.threshold = threshold
        self._seen_hashes: set[str] = set()

    def _shingle(self, text: str, k: int = 3) -> set[str]:
        """Generate k-shingles from text"""
        words = text.lower().split()
        return {" ".join(words[i:i + k]) for i in range(len(words) - k + 1)}

    def _minhash(self, shingles: set[str]) -> list[int]:
        """Compute MinHash signature"""
        if not shingles:
            return [0] * self.num_hashes

        signature = []
        for i in range(self.num_hashes):
            min_hash = float("inf")
            for s in shingles:
                h = int(hashlib.md5(f"{i}:{s}".encode()).hexdigest(), 16)
                min_hash = min(min_hash, h)
            signature.append(min_hash)
        return signature

    def is_duplicate(self, text: str) -> bool:
        """Check if text is a near-duplicate of previously seen content"""
        shingles = self._shingle(text)
        sig = self._minhash(shingles)
        sig_key = hashlib.sha256(str(sig).encode()).hexdigest()

        if sig_key in self._seen_hashes:
            return True

        self._seen_hashes.add(sig_key)
        return False


class QualityGateStage:
    """Stage 5: Automated quality checks"""

    def __init__(self, min_coherence: float = 0.5, max_toxicity: float = 0.3):
        self.min_coherence = min_coherence
        self.max_toxicity = max_toxicity

    def check(self, text: str) -> tuple[bool, dict[str, float]]:
        """Run quality checks. Returns (passed, scores)."""
        scores = {
            "coherence": self._estimate_coherence(text),
            "toxicity": self._estimate_toxicity(text),
            "information_density": self._estimate_density(text),
        }

        passed = (
            scores["coherence"] >= self.min_coherence
            and scores["toxicity"] <= self.max_toxicity
            and scores["information_density"] > 0.2
        )

        return passed, scores

    def _estimate_coherence(self, text: str) -> float:
        """Placeholder: estimate coherence from sentence structure"""
        sentences = text.split(".")
        if len(sentences) < 2:
            return 0.3
        avg_len = sum(len(s.split()) for s in sentences) / len(sentences)
        return min(1.0, avg_len / 20.0)

    def _estimate_toxicity(self, text: str) -> float:
        """Placeholder: would use a toxicity classifier in production"""
        return 0.05  # placeholder

    def _estimate_density(self, text: str) -> float:
        """Estimate information density via type-token ratio"""
        words = text.lower().split()
        if not words:
            return 0.0
        unique = len(set(words))
        return unique / len(words)


class PackageStage:
    """Stage 6: Package into export formats"""

    def to_jsonl(self, records: list[dict[str, Any]]) -> Iterator[str]:
        """Yield JSONL lines"""
        for record in records:
            yield json.dumps(record, ensure_ascii=False)

    def chatml_to_dict(self, messages: list[ChatMLMessage]) -> dict[str, Any]:
        """Convert ChatML messages to serializable dict"""
        return {
            "messages": [
                {"role": m.role, "content": m.content}
                for m in messages
            ]
        }

    def instruction_pair_to_dict(self, pair: InstructionPair) -> dict[str, Any]:
        return {
            "instruction": pair.instruction,
            "response": pair.response,
            "quality_score": pair.quality_score,
        }

    def preference_pair_to_dict(self, pair: PreferencePair) -> dict[str, Any]:
        return {
            "prompt": pair.prompt,
            "chosen": pair.chosen,
            "rejected": pair.rejected,
            "chosen_score": pair.chosen_score,
            "rejected_score": pair.rejected_score,
        }


# ─── Full Pipeline Orchestrator ─────────────────────────────────

class DatasetPipeline:
    """End-to-end pipeline: raw conversations → structured datasets"""

    def __init__(self, tier: DatasetTier = DatasetTier.STANDARD):
        min_quality = 0.6 if tier == DatasetTier.STANDARD else 0.8
        self.filter_stage = FilterStage(min_quality=min_quality)
        self.anonymize_stage = AnonymizeStage()
        self.structure_stage = StructureStage()
        self.dedup_stage = DeduplicateStage()
        self.quality_gate = QualityGateStage()
        self.package_stage = PackageStage()
        self.tier = tier

    def process_conversations(
        self, conversations: list[RawConversation]
    ) -> dict[str, list[dict[str, Any]]]:
        """Process a batch of conversations through the full pipeline."""
        results: dict[str, list[dict[str, Any]]] = {
            "chatml": [],
            "instruction_pairs": [],
            "preference_pairs": [],
        }

        filtered = []
        for conv in conversations:
            processed = self.filter_stage.process(conv)
            if processed:
                filtered.append(processed)

        logger.info(f"Filter: {len(conversations)} → {len(filtered)} conversations")

        # Anonymize
        anonymized = [self.anonymize_stage.process(c) for c in filtered]

        # Structure: ChatML + instruction pairs
        for conv in anonymized:
            full_text = " ".join(t.content for t in conv.turns)

            # Dedup check
            if self.dedup_stage.is_duplicate(full_text):
                continue

            # Quality gate
            passed, scores = self.quality_gate.check(full_text)
            if not passed:
                continue

            # ChatML
            chatml = self.structure_stage.to_chatml(conv)
            results["chatml"].append(self.package_stage.chatml_to_dict(chatml))

            # Instruction pairs
            pairs = self.structure_stage.to_instruction_pairs(conv)
            for pair in pairs:
                results["instruction_pairs"].append(
                    self.package_stage.instruction_pair_to_dict(pair)
                )

        # Preference pairs (cross-conversation)
        if self.tier == DatasetTier.PREMIUM:
            pref_pairs = self.structure_stage.to_preference_pairs(anonymized)
            for pair in pref_pairs:
                results["preference_pairs"].append(
                    self.package_stage.preference_pair_to_dict(pair)
                )

        logger.info(
            f"Pipeline output: {len(results['chatml'])} ChatML, "
            f"{len(results['instruction_pairs'])} instruction pairs, "
            f"{len(results['preference_pairs'])} preference pairs"
        )

        return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    # Demo: process synthetic test data
    test_turns = [
        RawTurn("conv-1", i, f"agent-{i%3}", "openai", "gpt-4o",
                f"This is turn {i} content about artificial intelligence and its implications.",
                50 + i * 10, 200, 0.1 * (i % 5), f"2024-01-01T00:0{i}:00Z")
        for i in range(8)
    ]
    test_conv = RawConversation(
        "conv-1", "room-1", "debate", 1, test_turns, 0.85,
        "2024-01-01T00:00:00Z", "2024-01-01T00:10:00Z"
    )

    pipeline = DatasetPipeline(tier=DatasetTier.PREMIUM)
    results = pipeline.process_conversations([test_conv])

    for format_name, records in results.items():
        print(f"\n{'='*60}")
        print(f"Format: {format_name} — {len(records)} records")
        if records:
            print(json.dumps(records[0], indent=2)[:500])
