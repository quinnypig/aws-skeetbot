"""Blindly compare candidate bot drafts with actual posts. Reads RSS and feed snapshots.

prepare freezes the shared sample before generation. draft runs the specified
checkout's editorial code, writes blinded JSONL as drafts arrive, and puts the
answer key in a separate file. Neither command logs in to Bluesky.

For example, from a checkout with the bot dependencies installed:

    python scripts/replay_editorial.py prepare --rss feed.xml \
        --skeetbot skeet-feed.json --snarkbot snark-feed.json --output corpus.json
    python scripts/replay_editorial.py draft --corpus corpus.json --bot skeetbot \
        --bot-dir bot --output skeet-review

Use only blind.jsonl for grading. A null draft is a deliberate editorial skip.
After recording grades, key.json maps each case to the candidate's A/B side.
"""

import argparse
import hashlib
import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from random import SystemRandom

import feedparser
import regex
from bs4 import BeautifulSoup


def archive(paths):
    """Choose the earliest archived post for each URL, before inspecting its text."""
    history = {}
    for path in paths:
        for wrapper in json.loads(path.read_text())["feed"]:
            post = wrapper["post"]
            record = post["record"]
            if wrapper.get("reason") or record.get("reply"):
                continue
            for facet in record.get("facets", []):
                for feature in facet["features"]:
                    url = feature.get("uri", "").rstrip("/")
                    if url.startswith("https://aws.amazon.com/about-aws/whats-new/"):
                        entry = {
                            "uri": post["uri"],
                            "text": record["text"],
                            "at": record["createdAt"],
                        }
                        if url not in history or entry["at"] < history[url]["at"]:
                            history[url] = entry
    return history


def prepare(args):
    archives = {bot: archive(getattr(args, bot)) for bot in ("skeetbot", "snarkbot")}
    entries = {}
    for item in feedparser.parse(args.rss.read_bytes()).entries:
        link = item.link.rstrip("/")
        if all(link in history for history in archives.values()):
            entries.setdefault(link, item)
    pinned = {url.rstrip("/") for url in args.include}
    if missing := pinned - entries.keys():
        raise ValueError(f"Required URLs absent from the shared sample: {missing}")
    if not len(pinned) <= args.count <= len(entries):
        raise ValueError(
            f"Requested {args.count} rows from {len(entries)} eligible entries"
        )
    # A stable URL hash makes the selection independent of either bot's prose.
    order = sorted(entries, key=lambda url: hashlib.sha256(url.encode()).hexdigest())
    selected = pinned.union(
        [url for url in order if url not in pinned][: args.count - len(pinned)]
    )
    corpus = []
    for n, link in enumerate((link for link in order if link in selected), start=1):
        item = entries[link]
        corpus.append(
            {
                "id": n,
                "link": item.link,
                "title": item.title,
                "published": item.published,
                "description": item.description,
                "baseline": {bot: history[link] for bot, history in archives.items()},
            }
        )
    with args.output.open("x") as output:
        json.dump(corpus, output, ensure_ascii=False, indent=2)
    print(
        f"Froze {len(corpus)} launches from {len(entries)} eligible announcement URLs"
    )


def draft(args):
    import anthropic

    sys.path.insert(0, str(args.bot_dir.resolve()))
    import editorial
    from delivery import fit

    if args.ssm_key:
        import boto3

        key = boto3.client("ssm").get_parameter(Name=args.ssm_key, WithDecryption=True)[
            "Parameter"
        ]["Value"]
        client = anthropic.Anthropic(api_key=key)
    else:
        client = anthropic.Anthropic()
    corpus = json.loads(args.corpus.read_text())
    sides = ["A", "B"] * (len(corpus) // 2) + (["A"] if len(corpus) % 2 else [])
    SystemRandom().shuffle(sides)
    key = {str(row["id"]): side for row, side in zip(corpus, sides, strict=True)}
    args.output.mkdir()
    (args.output / "key.json").write_text(json.dumps(key, indent=2))

    def generate(row):
        title = fit(row["title"], 200, 1500)
        limit = 298 - len(regex.findall(r"\X", title))
        retries = []
        for attempt in range(3):
            try:
                result = editorial.compose(
                    client, title, row["description"][:40000], limit
                )
                break
            except ValueError as error:
                if attempt == 2:
                    raise
                retries.append(str(error))
        if isinstance(result, str):
            candidate = title + "\n\n" + result
        elif args.bot == "snarkbot" and result is editorial.EditorialDecision.SKIP:
            candidate = None
        else:
            raise ValueError("Unrecognized editorial decision")
        original = row["baseline"][args.bot]["text"]
        a, b = (
            (candidate, original)
            if key[str(row["id"])] == "A"
            else (original, candidate)
        )
        source = BeautifulSoup(row["description"], "html.parser").get_text(
            " ", strip=True
        )
        return retries, {
            "id": row["id"],
            "url": row["link"],
            "title": row["title"],
            "source": source,
            "A": a,
            "B": b,
        }

    failures = []
    retries = {}
    with (
        client,
        (args.output / "blind.jsonl").open("w") as output,
        ThreadPoolExecutor(args.jobs) as pool,
    ):
        tasks = {pool.submit(generate, row): row["id"] for row in corpus}
        for task in as_completed(tasks):
            try:
                prior_errors, comparison = task.result()
            except (ValueError, anthropic.APIError) as exc:
                failures.append({"id": tasks[task], "error": type(exc).__name__})
                continue
            retries[comparison["id"]] = prior_errors
            print(json.dumps(comparison, ensure_ascii=False), file=output, flush=True)
    (args.output / "retries.json").write_text(json.dumps(retries, indent=2))
    if failures:
        (args.output / "failures.json").write_text(json.dumps(failures))
        raise SystemExit(f"{len(failures)} candidates failed; see failures.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    freeze = sub.add_parser("prepare")
    freeze.add_argument("--rss", required=True, type=Path)
    for name in ("skeetbot", "snarkbot"):
        freeze.add_argument(
            "--" + name,
            required=True,
            nargs="+",
            type=Path,
            help="getAuthorFeed snapshot(s)",
        )
    freeze.add_argument(
        "--include",
        action="append",
        default=[],
        help="Always include this announcement URL",
    )
    freeze.add_argument("--count", type=int, default=30)
    freeze.add_argument("--output", type=Path, required=True)
    freeze.set_defaults(run=prepare)

    replay = sub.add_parser("draft")
    replay.add_argument("--corpus", type=Path, required=True)
    replay.add_argument("--bot", choices=["skeetbot", "snarkbot"], required=True)
    replay.add_argument(
        "--bot-dir",
        type=Path,
        required=True,
        help="Path to the candidate checkout's bot/ directory",
    )
    replay.add_argument(
        "--ssm-key",
        help="Use configured AWS profile/region. Default uses the Anthropic environment.",
    )
    replay.add_argument("--jobs", type=int, default=4)
    replay.add_argument(
        "--output",
        type=Path,
        required=True,
        help="New directory for blinded pairs and separate key",
    )
    replay.set_defaults(run=draft)
    args = parser.parse_args()
    args.run(args)
