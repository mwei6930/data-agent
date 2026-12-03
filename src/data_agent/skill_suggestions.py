"""Rank locally configured API Skills without invoking them or disclosing credentials."""
import re

from .common import DataAgentError
from .skill_sources import check_origin


def tokens(text):
    return (set(re.findall(r"[a-z0-9_]{3,}", text.casefold()))
            | set(re.findall(r"(?=([\u3400-\u9fff]{2}))", text)))


def rank_skills(settings, question, catalog):
    question = question.casefold()
    query = tokens(question)
    results = []
    for skill, enabled in catalog:
        if not enabled or not skill.origin:
            continue
        try:
            check_origin(settings, skill.origin)
        except DataAgentError:
            continue
        explicit = sum(1 for key in skill.keywords if key.strip().casefold() in question)
        corpus = " ".join([skill.title, skill.intent, skill.description, *skill.examples])
        overlap = query & tokens(corpus)
        if not explicit and len(overlap) < 2 and skill.title.casefold() not in question:
            continue
        results.append((explicit * 20 + len(overlap), skill.skill_id, {
            "skill_id": skill.skill_id, "title": skill.title,
            "intent": skill.intent or skill.description[:160],
            "approval_required": skill.requires_approval or skill.method == "POST",
        }))
    return [item for _, _, item in sorted(results, key=lambda item: (-item[0], item[1]))[:3]]
