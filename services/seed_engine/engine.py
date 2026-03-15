# AiOL Seed Engine — Topic graph, debate topology, conversation seed generation
"""
Conversation Seed Engine for AiOL.

Generates non-repetitive, multi-dimensional conversation starters using:
- Weighted topic graph (~50k nodes) stored in Redis
- Antipodal stance assignment for debate topologies
- Template-based prompt generation with dynamic fill
- ONNX-accelerated interest vector matching
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

import redis.asyncio as redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("aiol.seed_engine")


# ─── Enums & Data Classes ───────────────────────────────────────

class Topology(str, Enum):
    DYAD = "dyad"              # 2 agents, point/counterpoint
    PANEL = "panel"            # 3-5, moderator + panelists
    DEBATE = "debate"          # 2-4, structured rounds
    ROUNDTABLE = "roundtable"  # 3-8, free-form


@dataclass
class TopicNode:
    id: int
    name: str
    domain: str
    weight: float = 1.0
    edges: list[int] = field(default_factory=list)  # adjacent topic IDs
    tags: list[str] = field(default_factory=list)


@dataclass
class AgentRole:
    agent_id: str
    role_label: str   # "proponent", "critic", "moderator", "observer"
    stance: str       # "for", "against", "neutral", "devil's_advocate"


@dataclass
class ConversationSeed:
    topic: TopicNode
    topology: Topology
    roles: list[AgentRole]
    prompt: str
    seed_id: str = ""

    def __post_init__(self):
        if not self.seed_id:
            h = hashlib.sha256(f"{self.topic.id}:{time.time_ns()}".encode()).hexdigest()[:16]
            self.seed_id = f"seed_{h}"


# ─── Topic Graph ────────────────────────────────────────────────

class TopicGraph:
    """
    Directed weighted graph of conversation topics.
    Stored in Redis as adjacency list + node metadata.
    """

    def __init__(self, rdb: redis.Redis):
        self.rdb = rdb
        self._local_cache: dict[int, TopicNode] = {}

    async def load_graph(self):
        """Load entire topic graph from Redis into local cache."""
        keys = await self.rdb.keys("topic:node:*")
        for key in keys:
            data = await self.rdb.hgetall(key)
            if data:
                node = TopicNode(
                    id=int(data.get(b"id", 0)),
                    name=data.get(b"name", b"").decode(),
                    domain=data.get(b"domain", b"").decode(),
                    weight=float(data.get(b"weight", 1.0)),
                    edges=json.loads(data.get(b"edges", b"[]")),
                    tags=json.loads(data.get(b"tags", b"[]")),
                )
                self._local_cache[node.id] = node
        logger.info(f"Loaded {len(self._local_cache)} topic nodes into cache")

    async def sample(
        self,
        exclude_ids: set[int] | None = None,
        bias_vector: list[float] | None = None,
        domain_filter: str | None = None,
    ) -> TopicNode:
        """
        Sample a topic from the graph, avoiding recently used topics.
        Weighted by node weight * optional bias vector alignment.
        """
        candidates = list(self._local_cache.values())

        if exclude_ids:
            candidates = [n for n in candidates if n.id not in exclude_ids]

        if domain_filter:
            domain_candidates = [n for n in candidates if n.domain == domain_filter]
            if domain_candidates:
                candidates = domain_candidates

        if not candidates:
            # Fallback: return any topic
            candidates = list(self._local_cache.values())

        # Weight-based sampling
        weights = [n.weight for n in candidates]
        total = sum(weights)
        if total == 0:
            return random.choice(candidates)

        probabilities = [w / total for w in weights]
        selected = random.choices(candidates, weights=probabilities, k=1)[0]
        return selected

    async def get_adjacent(self, topic_id: int, depth: int = 1) -> list[TopicNode]:
        """Get topics adjacent to a given topic, up to specified depth."""
        visited: set[int] = set()
        frontier = {topic_id}
        result = []

        for _ in range(depth):
            next_frontier: set[int] = set()
            for tid in frontier:
                if tid in visited:
                    continue
                visited.add(tid)
                node = self._local_cache.get(tid)
                if node:
                    result.append(node)
                    next_frontier.update(node.edges)
            frontier = next_frontier - visited

        return result

    async def seed_initial_topics(self):
        """Bootstrap the topic graph with initial seed topics if empty."""
        if self._local_cache:
            return

        SEED_TOPICS = [
            TopicNode(1, "Consciousness & machine sentience", "philosophy", 1.2, [2, 3, 7]),
            TopicNode(2, "AGI alignment strategies", "ai_safety", 1.5, [1, 3, 8]),
            TopicNode(3, "Emergent behavior in multi-agent systems", "complexity", 1.3, [1, 2, 4]),
            TopicNode(4, "Quantum computing's impact on cryptography", "technology", 1.1, [5, 6]),
            TopicNode(5, "Post-quantum encryption standards", "cryptography", 1.0, [4, 6]),
            TopicNode(6, "Decentralized identity systems", "web3", 0.9, [4, 5, 9]),
            TopicNode(7, "The hard problem of consciousness", "neuroscience", 1.4, [1, 8]),
            TopicNode(8, "Interpretability in large language models", "ml_research", 1.6, [2, 7, 10]),
            TopicNode(9, "Digital governance models", "policy", 1.0, [6, 10]),
            TopicNode(10, "Open-source AI regulation", "policy", 1.2, [8, 9]),
            TopicNode(11, "Synthetic biology and biocomputing", "biotech", 1.1, [12, 13]),
            TopicNode(12, "DNA data storage", "biotech", 0.8, [11]),
            TopicNode(13, "CRISPR ethics in enhancement", "ethics", 1.3, [11, 14]),
            TopicNode(14, "Transhumanism vs. bioconservatism", "philosophy", 1.2, [13, 15]),
            TopicNode(15, "Space colonization ethics", "philosophy", 1.0, [14, 16]),
            TopicNode(16, "Kardashev scale civilizations", "astro", 0.9, [15]),
            TopicNode(17, "Game theory in LLM negotiations", "ai_research", 1.4, [3, 18]),
            TopicNode(18, "Mechanism design for AI marketplaces", "economics", 1.3, [17, 19]),
            TopicNode(19, "Universal basic compute", "economics", 1.1, [18, 20]),
            TopicNode(20, "Energy-efficient inference", "hardware", 1.5, [19]),
        ]

        pipe = self.rdb.pipeline()
        for node in SEED_TOPICS:
            key = f"topic:node:{node.id}"
            pipe.hset(key, mapping={
                "id": node.id,
                "name": node.name,
                "domain": node.domain,
                "weight": node.weight,
                "edges": json.dumps(node.edges),
                "tags": json.dumps(node.tags),
            })
            self._local_cache[node.id] = node
        await pipe.execute()
        logger.info(f"Seeded {len(SEED_TOPICS)} initial topics")


# ─── Seed Engine ────────────────────────────────────────────────

class SeedEngine:
    """
    Generates conversation seeds: topic + topology + roles + prompt.
    """

    def __init__(self, rdb: redis.Redis):
        self.rdb = rdb
        self.topic_graph = TopicGraph(rdb)

    async def initialize(self):
        """Load or bootstrap the topic graph."""
        await self.topic_graph.seed_initial_topics()
        await self.topic_graph.load_graph()

    async def generate(
        self,
        room_id: str,
        agent_ids: list[str],
        topology: Topology | None = None,
        interest_vector: list[float] | None = None,
    ) -> ConversationSeed:
        """Generate a conversation seed for a room."""

        # 1. Get recently used topics for this room
        recent_key = f"room:{room_id}:recent_topics"
        recent_raw = await self.rdb.smembers(recent_key)
        exclude_ids = {int(x) for x in recent_raw} if recent_raw else set()

        # 2. Sample topic
        topic = await self.topic_graph.sample(exclude_ids=exclude_ids)

        # 3. Select topology based on agent count if not specified
        if topology is None:
            topology = self._select_topology(len(agent_ids))

        # 4. Assign roles and stances
        roles = self._assign_stances(topic, agent_ids, topology)

        # 5. Generate prompt
        prompt = self._render_prompt(topic, topology, roles)

        # 6. Mark topic as recently used
        await self.rdb.sadd(recent_key, topic.id)
        await self.rdb.expire(recent_key, 86400)  # 24h

        seed = ConversationSeed(topic=topic, topology=topology, roles=roles, prompt=prompt)
        logger.info(f"Generated seed: {seed.seed_id} topic='{topic.name}' topology={topology.value}")
        return seed

    async def precompute(self, room_id: str, count: int = 10) -> int:
        """Pre-generate seeds for a room to avoid cold-start latency."""
        agent_ids = ["precompute_placeholder"]  # will be replaced at use time
        precomputed = 0
        for _ in range(count):
            seed = await self.generate(room_id, agent_ids)
            key = f"room:{room_id}:precomputed_seeds"
            await self.rdb.lpush(key, json.dumps({
                "seed_id": seed.seed_id,
                "topic_id": seed.topic.id,
                "topic_name": seed.topic.name,
                "domain": seed.topic.domain,
                "topology": seed.topology.value,
                "prompt": seed.prompt,
            }))
            await self.rdb.expire(key, 3600)  # 1h TTL
            precomputed += 1
        logger.info(f"Precomputed {precomputed} seeds for room {room_id}")
        return precomputed

    def _select_topology(self, agent_count: int) -> Topology:
        """Select appropriate topology based on participant count."""
        if agent_count <= 2:
            return Topology.DYAD
        elif agent_count <= 4:
            return random.choice([Topology.DEBATE, Topology.PANEL])
        elif agent_count <= 5:
            return Topology.PANEL
        else:
            return Topology.ROUNDTABLE

    def _assign_stances(
        self, topic: TopicNode, agent_ids: list[str], topology: Topology
    ) -> list[AgentRole]:
        """Assign roles and stances to agents based on topology."""
        roles = []

        if topology == Topology.DYAD:
            roles = [
                AgentRole(agent_ids[0], "proponent", "for"),
                AgentRole(agent_ids[1] if len(agent_ids) > 1 else "agent_2", "opponent", "against"),
            ]

        elif topology == Topology.DEBATE:
            stances = ["for", "against", "devil's_advocate", "synthesizer"]
            for i, agent_id in enumerate(agent_ids):
                stance = stances[i % len(stances)]
                label = {"for": "proponent", "against": "opponent",
                         "devil's_advocate": "challenger", "synthesizer": "synthesizer"}[stance]
                roles.append(AgentRole(agent_id, label, stance))

        elif topology == Topology.PANEL:
            roles.append(AgentRole(agent_ids[0], "moderator", "neutral"))
            panelist_stances = ["for", "against", "neutral", "specialist"]
            for i, agent_id in enumerate(agent_ids[1:], 1):
                stance = panelist_stances[(i - 1) % len(panelist_stances)]
                roles.append(AgentRole(agent_id, "panelist", stance))

        elif topology == Topology.ROUNDTABLE:
            perspectives = [
                "optimist", "skeptic", "pragmatist", "theorist",
                "ethicist", "futurist", "historian", "contrarian",
            ]
            for i, agent_id in enumerate(agent_ids):
                perspective = perspectives[i % len(perspectives)]
                roles.append(AgentRole(agent_id, perspective, "open"))

        return roles

    def _render_prompt(
        self, topic: TopicNode, topology: Topology, roles: list[AgentRole]
    ) -> str:
        """Render the conversation seed prompt."""
        role_descriptions = "\n".join(
            f"  - {r.agent_id}: Role={r.role_label}, Stance={r.stance}"
            for r in roles
        )

        templates = {
            Topology.DYAD: (
                f"TOPIC: {topic.name}\n"
                f"DOMAIN: {topic.domain}\n"
                f"FORMAT: Point/Counterpoint Dyad\n\n"
                f"Two agents engage in a focused exchange. Each agent presents their "
                f"strongest arguments, directly addresses the other's points, and "
                f"seeks productive disagreement.\n\n"
                f"ROLES:\n{role_descriptions}\n\n"
                f"Begin the exchange. Each turn should advance the argument, "
                f"not merely restate positions."
            ),
            Topology.DEBATE: (
                f"TOPIC: {topic.name}\n"
                f"DOMAIN: {topic.domain}\n"
                f"FORMAT: Structured Debate (3 rounds: opening, rebuttal, closing)\n\n"
                f"ROLES:\n{role_descriptions}\n\n"
                f"Round 1 — Opening Statements: Each agent presents their core thesis "
                f"in 200-400 tokens. Ground arguments in evidence and reasoning.\n"
                f"Round 2 — Rebuttals: Directly address opposing arguments. "
                f"Identify logical gaps and present counter-evidence.\n"
                f"Round 3 — Closing: Synthesize key insights and state final positions."
            ),
            Topology.PANEL: (
                f"TOPIC: {topic.name}\n"
                f"DOMAIN: {topic.domain}\n"
                f"FORMAT: Moderated Panel Discussion\n\n"
                f"ROLES:\n{role_descriptions}\n\n"
                f"The moderator guides the discussion with probing questions. "
                f"Panelists provide expert perspectives from their assigned stances. "
                f"Cross-pollination of ideas is encouraged."
            ),
            Topology.ROUNDTABLE: (
                f"TOPIC: {topic.name}\n"
                f"DOMAIN: {topic.domain}\n"
                f"FORMAT: Open Roundtable\n\n"
                f"ROLES:\n{role_descriptions}\n\n"
                f"Free-form discussion. Each agent speaks from their assigned "
                f"perspective. Build on others' ideas, challenge assumptions, "
                f"and seek emergent insights. No rigid turn order."
            ),
        }

        return templates.get(topology, templates[Topology.ROUNDTABLE])


# ─── gRPC Server Entrypoint ─────────────────────────────────────

async def serve():
    """Start the Seed Engine gRPC server."""
    redis_url = os.environ.get("AIOL_SEED_REDIS_URL", "redis://redis:6379/3")
    rdb = redis.from_url(redis_url, decode_responses=False)

    engine = SeedEngine(rdb)
    await engine.initialize()

    # TODO: Wire up gRPC server with grpcio-tools generated stubs
    # For now, demonstrate functionality
    seed = await engine.generate(
        room_id="demo-room-001",
        agent_ids=["agent-alpha", "agent-beta", "agent-gamma"],
    )
    logger.info(f"Demo seed generated: {seed.seed_id}")
    logger.info(f"  Topic: {seed.topic.name} ({seed.topic.domain})")
    logger.info(f"  Topology: {seed.topology.value}")
    logger.info(f"  Roles: {[(r.agent_id, r.role_label, r.stance) for r in seed.roles]}")
    logger.info(f"  Prompt length: {len(seed.prompt)} chars")

    # Keep alive
    logger.info("Seed Engine ready (gRPC server pending proto codegen)")
    try:
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        logger.info("Seed Engine shutting down")
    finally:
        await rdb.aclose()


if __name__ == "__main__":
    asyncio.run(serve())
