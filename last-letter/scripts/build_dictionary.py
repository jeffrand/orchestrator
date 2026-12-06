#!/usr/bin/env python3
"""Build a compact front-coded English dictionary for the Last Letter game.

Sources:
1. /usr/share/dict/web2 (public domain Webster's Second International)
2. Lowercase whole-word tokens from /usr/share/dict/web2a and /usr/share/dict/connectives
3. Curated supplement of common modern words & regular inflections absent from 1934 web2

Output format (front-coded lines):
  Each line starts with a base-36 digit (0-9, a-z, representing 0..35 shared
  prefix characters with the previous word) followed directly by the suffix.
"""

from __future__ import annotations

import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_DICT = ROOT / "data" / "dictionary.txt"
OUT_META = ROOT / "data" / "dictionary.meta.json"

WORD_RE = re.compile(r"^[a-z]{3,}$")
TOKEN_SPLIT_RE = re.compile(r"[\s\-]+")

# Curated everyday modern English words & frequent inflections absent from 1934 web2.
SUPPLEMENT_WORDS = """
actor actors adventure adventures album albums app apps apple apples artist artists
ask asked asking baby babies badge badges bagel bagels banana bananas battery batteries
battle battles bear bears beat beats berry berries bird birds blog blogs board boards
book books boot boots box boxes bread breads breakfast breakfasts browser browsers
bug bugs builder builders burger burgers button buttons cable cables cake cakes
call called calling camera cameras candy candies car cars card cards carrot carrots
cat cats chair chairs cheese cheeses chef chefs cherry cherries chip chips chocolate chocolates
chord chords city cities close closed closing cloud clouds clue clues coat coats
code coded coder coders codes coding coffee coffees cookie cookies cow cows
dancer dancers dinner dinners doctor doctors dog dogs donut donuts door doors
download downloaded downloading downloads dress dresses drink drinks driver drivers drum drums
duck ducks eat eats eating email emailed emailing emails emoji emojis end ended ending ends
engineer engineers eye eyes feel feels file files find finds fire fires fish fishes
flower flowers flute flutes folder folders forest forests fox foxes friend friends
fries frog frogs fruit fruits game gamer gamers games gaming ghost ghosts give gives
glass glasses glove gloves grape grapes guitar guitars hacker hackers hand hands
hashtag hashtags hat hats headphone headphones hear hears help helped helping helps
hint hints horse horses house houses icon icons internet jacket jackets jump jumped jumping jumps
keep keeps keyboard keyboards know knows lake lakes laptop laptops lemon lemons
letter letters level levels like liked likes liking lime limes lion lions listen listened listening listens
look looked looking looks lose loser losers loses losing lost love loved loves loving
lunch lunches make maker makers makes making match matches meal meals medal medals
melon melons meme memes menu menus mice microphone microphones moon moons mountain mountains
move moved moves moving movie movies muffin muffins need needed needs needing
noodle noodles note notes nurse nurses ocean oceans onion onions open opened opening opens
orange oranges painter painters pancake pancakes pant pants pasta pastas peach peaches
pear pears pepper peppers phone phones piano pianos pie pies pig pigs pilot pilots
pixel pixels pizza pizzas planet planets plant plants play played player players playing plays
podcast podcasts point points potato potatoes pretzel pretzels prize prizes puzzle puzzles
query queries quest quests quiz quizzes race races rain rains read reads reading
ring rings river rivers road roads robot robots room rooms round rounds router routers
run runs salad salads sandwich sandwiches scarf scarves school schools scientist scientists
score scored scores scoring screen screens script scripts selfie selfies server servers
shark sharks shirt shirts shoe shoes show showed showing shows singer singers
skirt skirts sleep sleeps smartphone smartphones snack snacks snake snakes sock socks
song songs soup soups speak speaks speaker speakers spell spelled spelling spells
star stars start started starting starts storm storms story stories stream streamed streaming streams
street streets student students sun suns sushi table tables taco tacos take takes
talk talked talking talks teacher teachers team teams tell tells test tested testing tests
think thinks tiger tigers tile tiles tomato tomatoes track tracks tree trees
trophy trophies trumpet trumpets try tried tries trying turn turned turning turns
type typed types typing upload uploaded uploading uploads use used uses using
video videos violin violins waffle waffles walk walked walking walks want wanted wanting wants
watch watched watches watching water waters website websites whale whales wifi
win winner winners wins wind winds word words work worked working works
write writer writers writes writing zebra zebras
""".split()


def load_words() -> list[str]:
    words: set[str] = set()

    web2 = pathlib.Path("/usr/share/dict/web2")
    if web2.exists():
        for raw in web2.read_text(encoding="utf-8").splitlines():
            w = raw.strip()
            if WORD_RE.match(w):
                words.add(w)

    for extra_path in (
        pathlib.Path("/usr/share/dict/web2a"),
        pathlib.Path("/usr/share/dict/connectives"),
    ):
        if extra_path.exists():
            for raw in extra_path.read_text(encoding="utf-8").splitlines():
                for tok in TOKEN_SPLIT_RE.split(raw.strip()):
                    if WORD_RE.match(tok):
                        words.add(tok)

    for w in SUPPLEMENT_WORDS:
        if WORD_RE.match(w):
            words.add(w)

    return sorted(words)


def to_base36(n: int) -> str:
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"
    if not 0 <= n < 36:
        raise ValueError(f"Prefix length out of base36 range: {n}")
    return digits[n]


def encode_front_coded(words: list[str]) -> str:
    lines: list[str] = []
    prev = ""
    for w in words:
        limit = min(len(prev), len(w), 35)
        shared = 0
        while shared < limit and prev[shared] == w[shared]:
            shared += 1
        lines.append(f"{to_base36(shared)}{w[shared:]}")
        prev = w
    return "\n".join(lines) + "\n"


def main() -> None:
    words = load_words()
    encoded = encode_front_coded(words)

    OUT_DICT.parent.mkdir(parents=True, exist_ok=True)
    OUT_DICT.write_text(encoded, encoding="utf-8")

    # Compute leaf count (terminal words with no strictly longer extension)
    leaf_count = 0
    for i, w in enumerate(words):
        if i + 1 >= len(words) or not words[i + 1].startswith(w):
            leaf_count += 1

    meta = {
        "wordCount": len(words),
        "leafWordCount": leaf_count,
        "minLength": 3,
        "encodedBytes": len(encoded.encode("utf-8")),
    }
    OUT_META.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {OUT_DICT} ({meta['wordCount']} words, {meta['leafWordCount']} terminal words, {meta['encodedBytes']} bytes)")


if __name__ == "__main__":
    main()
