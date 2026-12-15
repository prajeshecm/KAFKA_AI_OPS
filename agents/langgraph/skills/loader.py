"""Skill loader for B8a: progressive disclosure of SKILL.md runbooks.

Levels:
    1. skills_index(): name + one-line description of every skill. Always in the prompt.
    2. load_skill(name): the full SKILL.md, loaded only when the task matches.
    3. (backlog) read_skill_file(skill, path): reference files under references/.

Security:
    Skill names come from the model, so they are untrusted input. load_skill only opens
    skills found by scanning SKILLS_DIR (allow-list), which blocks path traversal
    such as "../../.env".
"""
from pathlib import Path

from langchain_core.tools import tool

# Folder that holds one sub-folder per skill: skills/<name>/SKILL.md
SKILLS_DIR = Path(__file__).resolve().parent


def _read_frontmatter(path: Path) -> dict:
    """Read only the YAML-style header between the two '---' lines of a SKILL.md.

    Args:
        path (Path): Path to a SKILL.md file.

    Returns:
        dict: Header keys to values, e.g. {"name": "...", "description": "..."}.
            Empty if the file has no header.

    Note:
        Each value must sit on ONE line; a wrapped description is cut off.
    """
    print(f"[skills] reading header of {path.parent.name}/SKILL.md")
    lines = path.read_text().splitlines()
    meta = {}
    if lines and lines[0].strip() == "---":
        for line in lines[1:]:
            if line.strip() == "---":          # end of header
                break
            key, _, value = line.partition(":")
            meta[key.strip()] = value.strip()
    print(f"[skills] header keys found: {sorted(meta)}")
    return meta


def _known_skills() -> set:
    """Return the allow-list: names of every folder under SKILLS_DIR that has a SKILL.md.

    Returns:
        set[str]: Skill names, e.g. {"consumer-lag-triage"}.
    """
    known = {p.parent.name for p in SKILLS_DIR.glob("*/SKILL.md")}
    print(f"[skills] allow-list: {sorted(known)}")
    return known


def skills_index() -> str:
    """Build level 1: one line per skill, for the system prompt.

    Returns:
        str: An instruction line followed by "- name: description" for each skill.

    Raises:
        KeyError: If a SKILL.md header has no "name" or "description" (fail fast:
            a broken skill should stop startup, not load silently).
    """
    print(f"[skills-skills_index] step 1: scanning {SKILLS_DIR}")
    entries = []
    for skill_file in sorted(SKILLS_DIR.glob("*/SKILL.md")):
        meta = _read_frontmatter(skill_file)
        entries.append(f"- {meta['name']}: {meta['description']}")
    print(f"[skills-skills_index] step 1 done: index built with {len(entries)} skill(s)")
    return ("Available skills (call load_skill(name) before acting if one matches):\n"
            + "\n".join(entries))


@tool
def load_skill(name: str) -> str:
    """Load the full instructions of a skill by its exact name from the skills list."""
    # Note: this docstring is what the MODEL sees as the tool description, so it stays
    # one short sentence. Developer details are in the comments below.
    print(f"[skills-load_skill] step 2: model asked for skill {name!r}")

    # Step 2a: allow-list check (blocks "../../.env" and typos)
    if name not in _known_skills():
        print(f"[skills-load_skill] REJECTED unknown skill: {name!r}")
        return f"Unknown skill '{name}'. Known: {sorted(_known_skills())}"

    # Step 2b: read the full SKILL.md (level 2)
    text = (SKILLS_DIR / name / "SKILL.md").read_text()
    print(f"[skills-load_skill] step 2 done: loaded {name} ({len(text)} chars)")
    return text
