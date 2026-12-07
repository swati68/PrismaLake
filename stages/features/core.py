"""Text preprocessing and skill extraction for the features stage (Member 2).

Pure Python with no Spark imports, so it can be unit-tested directly and
called inside ``mapInPandas`` on each executor.

Definitions (also documented in the module README):

* Input text: title + body + structured skills field, missing parts skipped.
* Cleaning: lowercase, collapse spaces/tabs, keep line breaks, keep the
  symbols ``#``, ``+`` and ``.`` so C#, C++ and .NET survive.
* Skills: whole-word matches against ``SKILL_ALIASES``; sorted, unique,
  canonical names. May be empty.
* text_length: number of words in the cleaned text.
* unmapped_text_ratio: words in sentences/lines that contain no recognized
  skill, divided by text_length (same word unit). ratio * text_length gives
  the number of unmapped words.
* extraction_confidence: heuristic 0-1 score (NOT a calibrated probability):
  0.5 * min(n_skills, 5) / 5
  + 0.5 * share of skills confirmed by the structured field or seen 2+ times.
* Empty text: skills [], text_length 0, unmapped_text_ratio 0.0,
  extraction_confidence 0.0 (identify these rows by text_length == 0).
* Text with no skills: unmapped_text_ratio 1.0, extraction_confidence 0.0.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field

EXTRACTOR_VERSION = "skill-dict-v1"

# Canonical skill -> aliases as they appear in cleaned (lowercase) text.
# Deliberately excludes ambiguous English words (bare "go", "r", "c", "rest",
# "node") to avoid false matches such as "go to" or "the rest".
SKILL_ALIASES: dict[str, tuple[str, ...]] = {
    # Programming languages
    "python": ("python",),
    "java": ("java",),
    "javascript": ("javascript", "js", "ecmascript", "es6"),
    "typescript": ("typescript", "ts"),
    "c#": ("c#", "csharp", "c sharp"),
    "c++": ("c++", "cpp"),
    "golang": ("golang",),
    "rust": ("rust",),
    "php": ("php",),
    "ruby": ("ruby",),
    "kotlin": ("kotlin",),
    "swift": ("swift",),
    "objective-c": ("objective-c", "objective c", "objc"),
    "scala": ("scala",),
    "dart": ("dart",),
    "solidity": ("solidity",),
    "perl": ("perl",),
    "bash": ("bash", "shell scripting"),
    "powershell": ("powershell",),
    "1c": ("1c", "1c:enterprise", "1c enterprise"),
    "delphi": ("delphi",),
    "matlab": ("matlab",),
    "vba": ("vba",),
    # Web / frameworks
    ".net": (".net", "dotnet", ".net core", "asp.net"),
    "react": ("react", "reactjs", "react.js"),
    "react native": ("react native",),
    "angular": ("angular", "angularjs"),
    "vue": ("vue", "vue.js", "vuejs"),
    "node.js": ("node.js", "nodejs"),
    "express": ("express.js", "expressjs"),
    "next.js": ("next.js", "nextjs"),
    "django": ("django",),
    "flask": ("flask",),
    "fastapi": ("fastapi",),
    "spring": ("spring", "spring boot"),
    "laravel": ("laravel",),
    "symfony": ("symfony",),
    "rails": ("rails", "ruby on rails"),
    "flutter": ("flutter",),
    "html": ("html", "html5"),
    "css": ("css", "css3", "scss", "sass"),
    "jquery": ("jquery",),
    "redux": ("redux",),
    "graphql": ("graphql",),
    "rest api": ("rest api", "restful", "rest apis"),
    "grpc": ("grpc",),
    "websocket": ("websocket", "websockets"),
    "unity": ("unity", "unity3d"),
    "unreal engine": ("unreal engine", "unreal"),
    "wordpress": ("wordpress",),
    # Data / ML
    "sql": ("sql", "t-sql", "pl/sql"),
    "postgresql": ("postgresql", "postgres"),
    "mysql": ("mysql",),
    "mongodb": ("mongodb", "mongo"),
    "redis": ("redis",),
    "elasticsearch": ("elasticsearch", "elastic search"),
    "oracle": ("oracle",),
    "ms sql": ("ms sql", "mssql", "sql server"),
    "sqlite": ("sqlite",),
    "cassandra": ("cassandra",),
    "clickhouse": ("clickhouse",),
    "spark": ("spark", "pyspark", "apache spark"),
    "hadoop": ("hadoop", "hdfs"),
    "kafka": ("kafka",),
    "airflow": ("airflow",),
    "pandas": ("pandas",),
    "numpy": ("numpy",),
    "machine learning": ("machine learning", "ml"),
    "deep learning": ("deep learning",),
    "nlp": ("nlp", "natural language processing"),
    "computer vision": ("computer vision",),
    "tensorflow": ("tensorflow",),
    "pytorch": ("pytorch",),
    "scikit-learn": ("scikit-learn", "sklearn"),
    "power bi": ("power bi", "powerbi"),
    "tableau": ("tableau",),
    "excel": ("excel",),
    "etl": ("etl",),
    "data analysis": ("data analysis", "data analytics"),
    # Cloud / DevOps
    "aws": ("aws", "amazon web services"),
    "azure": ("azure",),
    "gcp": ("gcp", "google cloud"),
    "docker": ("docker",),
    "kubernetes": ("kubernetes", "k8s"),
    "terraform": ("terraform",),
    "ansible": ("ansible",),
    "jenkins": ("jenkins",),
    "ci/cd": ("ci/cd", "ci cd", "continuous integration"),
    "git": ("git", "github", "gitlab", "bitbucket"),
    "linux": ("linux", "ubuntu", "centos", "debian"),
    "windows server": ("windows server",),
    "nginx": ("nginx",),
    "apache": ("apache",),
    "prometheus": ("prometheus",),
    "grafana": ("grafana",),
    "networking": ("networking", "tcp/ip", "dns", "vpn"),
    "microservices": ("microservices", "microservice"),
    # Mobile
    "android": ("android",),
    "ios": ("ios",),
    # Testing / QA
    "qa": ("qa", "quality assurance"),
    "manual testing": ("manual testing",),
    "test automation": ("test automation", "automation testing", "automated testing"),
    "selenium": ("selenium",),
    "cypress": ("cypress",),
    "playwright": ("playwright",),
    "jest": ("jest",),
    "pytest": ("pytest",),
    "junit": ("junit",),
    "postman": ("postman",),
    "jira": ("jira",),
    # Blockchain
    "blockchain": ("blockchain",),
    "web3": ("web3",),
    "ethereum": ("ethereum",),
    "smart contracts": ("smart contracts", "smart contract"),
    # Design / product / other roles
    "figma": ("figma",),
    "photoshop": ("photoshop",),
    "ui/ux": ("ui/ux", "ux/ui", "ux", "ui design", "user experience"),
    "seo": ("seo",),
    "project management": ("project management",),
    "scrum": ("scrum",),
    "agile": ("agile", "kanban"),
    "product management": ("product management",),
    "business analysis": ("business analysis",),
    "customer support": ("customer support", "customer service", "technical support"),
    "sales": ("sales",),
    "marketing": ("marketing", "digital marketing"),
    "recruiting": ("recruiting", "recruitment", "sourcing"),
    "crm": ("crm", "salesforce", "hubspot"),
    "xml": ("xml",),
    "json": ("json",),
}

# Characters that count as part of a word when checking match boundaries.
_WORD_CHARS = "a-z0-9"


def _alias_pattern(alias: str) -> str:
    return rf"(?<![{_WORD_CHARS}]){re.escape(alias)}(?![{_WORD_CHARS}])"


# Longest aliases first so "react native" wins over "react" at the same spot.
_ALIAS_TO_SKILL: dict[str, str] = {
    alias: skill for skill, aliases in SKILL_ALIASES.items() for alias in aliases
}
_SKILL_REGEX = re.compile(
    "|".join(_alias_pattern(a) for a in sorted(_ALIAS_TO_SKILL, key=len, reverse=True))
)

# Split after . ! ? ; when followed by whitespace, and on line breaks.
# ".NET" and "8.2" survive because the dot is not followed by whitespace.
_SENTENCE_SPLIT = re.compile(r"(?<=[.!?;])\s+|\n+")
_INLINE_SPACE = re.compile(r"[ \t\r\f\v]+")


@dataclass(frozen=True)
class TextFeatures:
    skills: list[str] = field(default_factory=list)
    extraction_confidence: float = 0.0
    unmapped_text_ratio: float = 0.0
    text_length: int = 0
    embedding_text: str = ""


def _as_text(value: object) -> str:
    """Return a string, treating None/NaN/non-strings as missing."""
    if isinstance(value, str):
        return value
    if isinstance(value, float) and math.isnan(value):
        return ""
    return ""


def clean_text(*parts: object) -> str:
    """Join non-empty parts with line breaks, lowercase, tidy whitespace."""
    lines: list[str] = []
    for part in parts:
        for line in _as_text(part).lower().splitlines():
            line = _INLINE_SPACE.sub(" ", line).strip()
            if line:
                lines.append(line)
    return "\n".join(lines)


def split_sentences(cleaned: str) -> list[str]:
    return [s.strip() for s in _SENTENCE_SPLIT.split(cleaned) if s and s.strip()]


def find_skill_counts(cleaned: str) -> dict[str, int]:
    """Count occurrences of each canonical skill in already-cleaned text."""
    counts: dict[str, int] = {}
    for match in _SKILL_REGEX.finditer(cleaned):
        skill = _ALIAS_TO_SKILL[match.group(0)]
        counts[skill] = counts.get(skill, 0) + 1
    return counts


def extract_features(title: object, body: object, skills_field: object) -> TextFeatures:
    """Compute all text features for one candidate or job."""
    cleaned = clean_text(title, body, skills_field)
    if not cleaned:
        return TextFeatures()

    counts = find_skill_counts(cleaned)
    skills = sorted(counts)

    text_length = len(cleaned.split())
    unmapped_words = sum(
        len(s.split()) for s in split_sentences(cleaned) if not _SKILL_REGEX.search(s)
    )
    unmapped_ratio = unmapped_words / text_length if text_length else 0.0

    if skills:
        structured = set(find_skill_counts(clean_text(skills_field)))
        confirmed = sum(1 for s in skills if s in structured or counts[s] >= 2)
        coverage = min(len(skills), 5) / 5
        confidence = 0.5 * coverage + 0.5 * (confirmed / len(skills))
    else:
        confidence = 0.0

    return TextFeatures(
        skills=skills,
        extraction_confidence=round(confidence, 4),
        unmapped_text_ratio=unmapped_ratio,
        text_length=text_length,
        embedding_text=cleaned.replace("\n", " "),
    )


# --- Spark batch assembly (pure: pandas in, pandas out) -------------------------

# Source text columns per entity, in the order they are joined.
TEXT_COLUMNS = {
    "candidates": ("candidate_id", "title", "resume_text", "skills_text"),
    "jobs": ("job_id", "title", "description", "required_skills_text"),
}
ENCODE_BATCH_SIZE = 64


def model_version(model_name: str, revision: str) -> str:
    """Identify both the embedding model and the extraction rules used."""
    if not model_name or not revision:
        raise ValueError("Model name and revision are required for model_version")
    return f"{model_name}@{revision};{EXTRACTOR_VERSION}"


def build_feature_batch(batch, encode, run_id: str, version: str):
    """Turn one pandas batch of (id, title, body, skills_field) into feature rows.

    ``encode`` maps a list of texts to an (n, 384) array of unit vectors. It is
    injected so tests can use a fake encoder and executors can reuse one model.
    """
    import pandas as pd

    if list(batch.columns) != ["id", "title", "body", "skills_field"]:
        raise ValueError(f"Unexpected feature input columns: {list(batch.columns)}")
    features = [
        extract_features(title, body, skills)
        for title, body, skills in zip(
            batch["title"], batch["body"], batch["skills_field"], strict=True
        )
    ]
    texts = [f.embedding_text for f in features]
    vectors = []
    for start in range(0, len(texts), ENCODE_BATCH_SIZE):
        vectors.extend(encode(texts[start : start + ENCODE_BATCH_SIZE]).tolist())
    return pd.DataFrame(
        {
            "id": batch["id"].tolist(),
            "skills": [f.skills for f in features],
            "extraction_confidence": [f.extraction_confidence for f in features],
            "unmapped_text_ratio": [f.unmapped_text_ratio for f in features],
            "text_length": [f.text_length for f in features],
            "embedding": vectors,
            "model_version": [version] * len(features),
            "run_id": [run_id] * len(features),
        }
    )
