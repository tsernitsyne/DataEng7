import json
import re
from urllib.request import Request, urlopen

WORK_QUESTION = {
    "type": "choice",
    "instructions": (
        "Which work arrangement is explicitly available for this position? "
        "Office addresses, perks, flexible hours and interview locations alone do not specify it. "
        "Respect negations. Select remote if full remote work is available as an option. "
        "If the work arrangement changes after probation, classify the arrangement at hiring."
    ),
    "criteria": {
        "office": "On-site office work",
        "hybrid": "A combination of required office days and remote days",
        "remote": "Fully remote work is available",
        "unspecified": "The work arrangement is not stated",
    },
}
GRADE_QUESTION = {
    "type": "choice",
    "instructions": (
        "What is the seniority of the hire? Give priority to an explicit grade in the title. "
        "Otherwise use role responsibilities and required experience. "
        "Ignore the seniority of colleagues mentioned in the description."
    ),
    "criteria": {
        "junior": "Entry-level developer or intern working with mentorship",
        "middle": "Independent mid-level developer",
        "senior": "Senior engineer responsible for complex technical decisions",
        "lead": "Lead engineer or team lead responsible for technical direction of the team",
    },
}
FORMAT_PRIORITY = ("удалённо", "гибрид", "офис", "не указано")
FORMAT_LABELS = {
    "office": "офис", "hybrid": "гибрид", "remote": "удалённо", "unspecified": "не указано",
}


def chunks(text, size=1500, overlap=200):
    """Prefer paragraph, line, sentence and word boundaries, in that order."""
    if not 0 <= overlap < size // 2:
        raise ValueError("Нужно 0 <= overlap < size/2")
    start = 0
    while start < len(text):
        limit = min(start + size, len(text))
        end = limit
        if end < len(text):
            latter_half = start + size // 2
            for pattern in (r"\n\s*\n", r"\n", r"[.!?;]\s+", r"\s+"):
                margins = list(re.finditer(pattern, text[latter_half:limit]))
                if margins:
                    end = latter_half + margins[-1].end()
                    break
        yield text[start:end]
        if end == len(text):
            return
        # Keep the overlapping prefix on a word boundary when possible.
        start = end - overlap
        space = re.search(r"\s+", text[start:end])
        if space and space.end() < overlap:
            start += space.end()
    if not text:
        yield ""


class DecisionModel:
    def __init__(self, base_url, name):
        self.endpoint = base_url.rstrip("/") + "/v1/systemone"
        self.name = name

    def ask(self, title, description, questions):
        payload = {
            "model": self.name,
            "state": f"Job title: {title}\nJob description:\n{description}",
            "questions": questions,
        }
        request = Request(self.endpoint, json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                          {"Content-Type": "application/json"})
        with urlopen(request, timeout=90) as response:
            body = json.load(response)
        choices = {name: body["answers"][name]["choice"] for name in questions}
        for name, choice in choices.items():
            if choice not in questions[name]["criteria"]:
                raise ValueError(f"Недопустимый ответ {name}: {choice!r}")
        if "work_format" in choices:
            choices["work_format"] = FORMAT_LABELS[choices["work_format"]]
        return choices

    def format_chunks(self, row, mode="recursive"):
        description = row["description"]
        if mode == "recursive":
            parts = chunks(description)
        else:
            size, step = {"fixed": (1000, 1000), "window": (1500, 1300)}[mode]
            stop = max(len(description) - (size - step), 1)
            parts = (description[start:start + size] for start in range(0, stop, step))
        answers = [
            self.ask(row["name"], part, {"work_format": WORK_QUESTION})["work_format"]
            for part in parts
        ]
        return next(label for label in FORMAT_PRIORITY if label in answers), answers

    def classify(self, row, chunk_threshold=None, chunk_mode="recursive"):
        questions = {"grade": GRADE_QUESTION, "work_format": WORK_QUESTION}
        if chunk_threshold is not None and len(row["description"]) > chunk_threshold:
            grade = self.ask(row["name"], row["description"], {"grade": GRADE_QUESTION})
            work_format, _ = self.format_chunks(row, chunk_mode)
            return {**grade, "work_format": work_format}
        return self.ask(row["name"], row["description"], questions)
