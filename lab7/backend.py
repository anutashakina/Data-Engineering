import html
import re
import time

MODEL = "regex-v1"
DELAY = 1.2

# Stem endings cover Russian inflection. Prefer the vacancy title to requirements.
GRADES = {
    "lead": r"lead|team[ -]?lead|tech[ -]?lead|тим[ -]?лид\w*|техлид\w*|лид|ведущ\w*|руководител\w*",
    "senior": r"senior|sr|сень?ор\w*|синь?ор\w*|старш\w*",
    "middle": r"middle|mid|мидд?л\w*|среднего уровня",
    "junior": r"junior|jr|джун\w*|младш\w*|стажер\w*|intern|начинающ\w*",
}


def normalize(text):
    return " ".join(re.sub("<[^>]+>", " ", html.unescape(text)).lower().replace("ё", "е").split())


def classify(name, description):
    title, body = normalize(name), normalize(description)
    grade = next((label for text in (title, body) for label, pattern in GRADES.items()
                  if re.search(r"\b(?:" + pattern + r")\b", text)), "unknown")
    text = title + " " + body
    text = re.sub(r"\b(?:не|без)\s+(?:удален\w*|гибрид\w*|офис\w*)", "", text)
    text = re.sub(r"\bудален\w* (?:работ\w* )?не (?:предусмотрен\w*|рассматрива\w*|возмож\w*)", "", text)
    if re.search(r"\b(?:гибрид\w*|hybrid|смешанн\w* формат|частично удален\w*)\b", text):
        mode = "гибрид"
    elif re.search(r"\b(?:удален(?:но|ка|ку|ке|ки|ный|ная|ном|ную|ной|ным|ного)|remote|дистанционн\w*|из дома)\b", text):
        mode = "удалённо"
    elif re.search(r"\b(?:офис\w*|office|on[ -]?site|очно)\b", text):
        mode = "офис"
    else:
        mode = "не указано"
    return grade, mode


def infer(vacancy):
    time.sleep(DELAY)
    return classify(vacancy["name"], vacancy["description"])
