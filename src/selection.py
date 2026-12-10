"""Python-developer variant selection, carried over from Homework 3."""

import re


PROGRAMMER_ROLE = "программист, разработчик"
DEVELOPMENT_LEAD_ROLE = "руководитель группы разработки"

PYTHON_PATTERN = re.compile(
    r"\bpython(?:\s*\d+(?:\.\d+)*)?\b|\bphyton\b",
    re.IGNORECASE,
)

FRAMEWORK_PATTERN = re.compile(
    r"\b(?:django|fastapi|flask|tornado|pyramid|bottle|sanic|aiohttp)\b",
    re.IGNORECASE,
)

DEVELOPER_TITLE_PATTERN = re.compile(
    r"\b(?:developer|разработчик|программист|backend|back[\s-]?end|"
    r"full[\s-]?stack|software\s+engineer|etl)\b|разработк",
    re.IGNORECASE,
)

TEACHING_TITLE_PATTERN = re.compile(
    r"тьютор|преподавател|учител",
    re.IGNORECASE,
)

OTHER_SPECIALIZATION_PATTERN = re.compile(
    r"c\s*/\s*c\+\+|c\+\+|(?<!\w)c#(?!\w)|с\+\+|"
    r"\b(?:go|golang|java|php|ruby|rust|kotlin|swift|scala|perl|sql|"
    r"bitrix|1с|javascript|typescript|node(?:\.js)?|unity|unreal)\b|"
    r"\.net|front[\s-]?end|фронтенд|"
    r"реверс[\s-]?инженер|reverse[\s-]?engineer|"
    r"микроконтроллер\w*|embedded",
    re.IGNORECASE,
)


def is_python_developer(row: dict) -> bool:
    """Apply the same role/title/skill rules as the submitted Homework 3 code."""
    role = str(row.get("role") or "").strip().casefold()
    name = str(row.get("name") or "")
    skills = str(row.get("key_skills") or "")

    if role not in {PROGRAMMER_ROLE, DEVELOPMENT_LEAD_ROLE}:
        return False

    if TEACHING_TITLE_PATTERN.search(name):
        return False

    python_in_name = bool(PYTHON_PATTERN.search(name))
    framework_in_name = bool(FRAMEWORK_PATTERN.search(name))

    if role == DEVELOPMENT_LEAD_ROLE:
        return python_in_name or framework_in_name

    development_title = bool(DEVELOPER_TITLE_PATTERN.search(name))

    if python_in_name:
        return development_title

    if framework_in_name:
        return (
            development_title
            and not OTHER_SPECIALIZATION_PATTERN.search(name)
        )

    if OTHER_SPECIALIZATION_PATTERN.search(name):
        return False

    return development_title and bool(
        PYTHON_PATTERN.search(skills)
        or FRAMEWORK_PATTERN.search(skills)
    )


def parse_skills(value: str | None) -> list[str]:
    """Split semicolon-separated skills, trim, case-fold, deduplicate, sort."""
    return sorted({
        skill.strip().casefold()
        for skill in (value or "").split(";")
        if skill.strip()
    })


def spark_python_developer_condition(F, role_column, name_column, skills_column):
    """Return the Homework 3 selection rule as native Spark SQL expressions.

    Keeping this logic in Spark avoids starting a Python worker for every input
    partition and lets Spark execute the regular expressions in its JVM engine.
    """
    role = F.lower(F.trim(F.coalesce(role_column, F.lit(""))))
    name = F.lower(F.coalesce(name_column, F.lit("")))
    skills = F.lower(F.coalesce(skills_column, F.lit("")))

    # Java's Unicode regex mode makes word boundaries behave like Python's
    # Unicode-aware \b / \w for Russian titles and Latin technology names.
    python_in_name = name.rlike("(?U)" + PYTHON_PATTERN.pattern)
    python_in_skills = skills.rlike("(?U)" + PYTHON_PATTERN.pattern)
    framework_in_name = name.rlike("(?U)" + FRAMEWORK_PATTERN.pattern)
    framework_in_skills = skills.rlike("(?U)" + FRAMEWORK_PATTERN.pattern)
    developer_title = name.rlike("(?U)" + DEVELOPER_TITLE_PATTERN.pattern)
    teaching_title = name.rlike("(?U)" + TEACHING_TITLE_PATTERN.pattern)
    other_specialization = name.rlike("(?U)" + OTHER_SPECIALIZATION_PATTERN.pattern)

    programmer = role == PROGRAMMER_ROLE
    development_lead = role == DEVELOPMENT_LEAD_ROLE
    programmer_match = (
        (python_in_name & developer_title)
        | (
            ~python_in_name
            & framework_in_name
            & developer_title
            & ~other_specialization
        )
        | (
            ~python_in_name
            & ~framework_in_name
            & ~other_specialization
            & developer_title
            & (python_in_skills | framework_in_skills)
        )
    )
    return (
        ~teaching_title
        & (
            (development_lead & (python_in_name | framework_in_name))
            | (programmer & programmer_match)
        )
    )
