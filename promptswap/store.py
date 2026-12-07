"""SQLite persistence and canonical-prompt voting engine for PromptSwap."""

from __future__ import annotations

import json
import re
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from promptswap.seed import SEED_APPS

VALID_CATEGORIES = (
    "Productivity",
    "Writing",
    "Finance",
    "Learning",
    "Dev Tools",
    "Automation",
    "Wellness",
    "Design",
    "Communication",
    "Other",
)

VALID_MODELS = (
    "Any LLM",
    "Claude",
    "ChatGPT",
    "Gemini",
    "Local / Ollama",
)

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_VAR_RE = re.compile(r"\{\{\s*([a-zA-Z0-9_ -]{1,40})\s*\}\}")


def slugify(text: str) -> str:
    slug = _SLUG_RE.sub("-", text.strip().lower()).strip("-")
    return slug[:64] or "app"


def extract_variables(prompt_body: str) -> list[str]:
    seen: list[str] = []
    for match in _VAR_RE.finditer(prompt_body or ""):
        name = match.group(1).strip()
        if name and name not in seen:
            seen.append(name)
    return seen


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


class ValidationError(ValueError):
    """Raised when client input fails validation."""


class NotFoundError(KeyError):
    """Raised when an app or prompt does not exist."""


class ConflictError(ValueError):
    """Raised when creating a duplicate resource."""


class PromptSwapStore:
    """Thread-safe SQLite store supporting many prompts per app, voting, and canonical prompts."""

    def __init__(self, db_path: str | Path, *, seed: bool = True) -> None:
        self.db_path = Path(db_path)
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON")
            if str(self.db_path) != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL")
            self._init_schema()
            if seed:
                self._seed_if_empty()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS apps (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                slug TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                category TEXT NOT NULL,
                tagline TEXT NOT NULL,
                monthly_cost INTEGER NOT NULL DEFAULT 0,
                website_domain TEXT NOT NULL DEFAULT '',
                pinned_canonical_prompt_id INTEGER NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS prompts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                app_id INTEGER NOT NULL REFERENCES apps(id) ON DELETE CASCADE,
                title TEXT NOT NULL,
                summary TEXT NOT NULL,
                prompt_body TEXT NOT NULL,
                target_model TEXT NOT NULL DEFAULT 'Any LLM',
                replaces_features_json TEXT NOT NULL DEFAULT '[]',
                author TEXT NOT NULL DEFAULT 'anonymous',
                forked_from_id INTEGER NULL REFERENCES prompts(id) ON DELETE SET NULL,
                seed_upvotes INTEGER NOT NULL DEFAULT 0,
                seed_downvotes INTEGER NOT NULL DEFAULT 0,
                seed_canonical_votes INTEGER NOT NULL DEFAULT 0,
                copy_count INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS votes (
                prompt_id INTEGER NOT NULL REFERENCES prompts(id) ON DELETE CASCADE,
                voter_id TEXT NOT NULL,
                value INTEGER NOT NULL CHECK (value IN (-1, 1)),
                updated_at TEXT NOT NULL,
                PRIMARY KEY (prompt_id, voter_id)
            );

            CREATE TABLE IF NOT EXISTS canonical_votes (
                app_id INTEGER NOT NULL REFERENCES apps(id) ON DELETE CASCADE,
                prompt_id INTEGER NOT NULL REFERENCES prompts(id) ON DELETE CASCADE,
                voter_id TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (app_id, voter_id)
            );

            CREATE INDEX IF NOT EXISTS idx_prompts_app_id ON prompts(app_id);
            CREATE INDEX IF NOT EXISTS idx_votes_prompt_id ON votes(prompt_id);
            CREATE INDEX IF NOT EXISTS idx_canonical_votes_prompt_id ON canonical_votes(prompt_id);
            """
        )
        self._conn.commit()

    def _seed_if_empty(self) -> None:
        count = self._conn.execute("SELECT COUNT(*) FROM apps").fetchone()[0]
        if count > 0:
            return
        now = _utc_now()
        for app_data in SEED_APPS:
            cur = self._conn.execute(
                """
                INSERT INTO apps (slug, name, category, tagline, monthly_cost, website_domain, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    app_data["slug"],
                    app_data["name"],
                    app_data["category"],
                    app_data["tagline"],
                    int(app_data.get("monthly_cost", 0)),
                    app_data.get("website_domain", ""),
                    now,
                ),
            )
            app_id = int(cur.lastrowid)
            for prompt_data in app_data.get("prompts", []):
                self._conn.execute(
                    """
                    INSERT INTO prompts (
                        app_id, title, summary, prompt_body, target_model,
                        replaces_features_json, author, seed_upvotes, seed_downvotes,
                        seed_canonical_votes, copy_count, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        app_id,
                        prompt_data["title"],
                        prompt_data["summary"],
                        prompt_data["prompt_body"],
                        prompt_data.get("target_model", "Any LLM"),
                        json.dumps(prompt_data.get("replaces_features", [])),
                        prompt_data.get("author", "community"),
                        int(prompt_data.get("initial_upvotes", 0)),
                        int(prompt_data.get("initial_downvotes", 0)),
                        int(prompt_data.get("initial_canonical_votes", 0)),
                        int(prompt_data.get("copy_count", 0)),
                        now,
                    ),
                )
        self._conn.commit()

    def _fetch_prompts_for_app_id(
        self, app_row: sqlite3.Row, voter_id: str | None = None
    ) -> tuple[list[dict[str, Any]], int | None, str]:
        app_id = int(app_row["id"])
        pinned_id = app_row["pinned_canonical_prompt_id"]
        rows = self._conn.execute(
            """
            SELECT
                p.*,
                fp.title AS forked_from_title,
                COALESCE(SUM(CASE WHEN v.value = 1 THEN 1 ELSE 0 END), 0) AS live_upvotes,
                COALESCE(SUM(CASE WHEN v.value = -1 THEN 1 ELSE 0 END), 0) AS live_downvotes,
                (SELECT COUNT(*) FROM canonical_votes cv WHERE cv.prompt_id = p.id) AS live_canonical_votes,
                (SELECT value FROM votes uv WHERE uv.prompt_id = p.id AND uv.voter_id = ?) AS user_vote,
                (SELECT CASE WHEN cv2.prompt_id = p.id THEN 1 ELSE 0 END
                 FROM canonical_votes cv2
                 WHERE cv2.app_id = p.app_id AND cv2.voter_id = ?
                 LIMIT 1) AS user_endorsed_canonical
            FROM prompts p
            LEFT JOIN prompts fp ON fp.id = p.forked_from_id
            LEFT JOIN votes v ON v.prompt_id = p.id
            WHERE p.app_id = ?
            GROUP BY p.id
            """,
            (voter_id or "", voter_id or "", app_id),
        ).fetchall()

        prompts: list[dict[str, Any]] = []
        valid_prompt_ids: set[int] = set()
        for row in rows:
            pid = int(row["id"])
            valid_prompt_ids.add(pid)
            upvotes = int(row["seed_upvotes"]) + int(row["live_upvotes"])
            downvotes = int(row["seed_downvotes"]) + int(row["live_downvotes"])
            score = upvotes - downvotes
            canonical_votes = int(row["seed_canonical_votes"]) + int(row["live_canonical_votes"])
            try:
                features = json.loads(row["replaces_features_json"])
                if not isinstance(features, list):
                    features = []
            except json.JSONDecodeError:
                features = []
            prompts.append(
                {
                    "id": pid,
                    "app_id": app_id,
                    "title": row["title"],
                    "summary": row["summary"],
                    "prompt_body": row["prompt_body"],
                    "target_model": row["target_model"],
                    "replaces_features": [str(f) for f in features],
                    "variables": extract_variables(row["prompt_body"]),
                    "author": row["author"],
                    "forked_from_id": row["forked_from_id"],
                    "forked_from_title": row["forked_from_title"],
                    "upvotes": upvotes,
                    "downvotes": downvotes,
                    "score": score,
                    "canonical_votes": canonical_votes,
                    "copy_count": int(row["copy_count"]),
                    "user_vote": int(row["user_vote"]) if row["user_vote"] is not None else 0,
                    "user_endorsed_canonical": bool(row["user_endorsed_canonical"]),
                    "created_at": row["created_at"],
                    "is_canonical": False,
                    "canonical_source": None,
                }
            )

        canonical_id: int | None = None
        canonical_mode = "auto"
        if pinned_id is not None and int(pinned_id) in valid_prompt_ids:
            canonical_id = int(pinned_id)
            canonical_mode = "pinned"
        elif prompts:
            winner = max(
                prompts,
                key=lambda item: (
                    item["score"],
                    item["canonical_votes"],
                    item["upvotes"],
                    -item["id"],
                ),
            )
            canonical_id = winner["id"]
            canonical_mode = "auto"

        for item in prompts:
            if canonical_id is not None and item["id"] == canonical_id:
                item["is_canonical"] = True
                item["canonical_source"] = canonical_mode

        return prompts, canonical_id, canonical_mode

    def list_apps(
        self,
        *,
        query: str = "",
        category: str = "",
        sort: str = "popular",
        voter_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            app_rows = self._conn.execute("SELECT * FROM apps ORDER BY id ASC").fetchall()
            q = query.strip().lower()
            cat = category.strip().lower()

            all_categories: dict[str, int] = {}
            total_prompts_all = 0
            total_votes_all = 0
            total_monthly_savings = 0

            apps_out: list[dict[str, Any]] = []
            for row in app_rows:
                prompts, canonical_id, canonical_mode = self._fetch_prompts_for_app_id(
                    row, voter_id=voter_id
                )
                all_categories[row["category"]] = all_categories.get(row["category"], 0) + 1
                prompt_count = len(prompts)
                total_score = sum(p["score"] for p in prompts)
                total_votes = sum(p["upvotes"] + p["downvotes"] for p in prompts)
                total_prompts_all += prompt_count
                total_votes_all += total_votes
                total_monthly_savings += int(row["monthly_cost"])

                canonical_prompt = next((p for p in prompts if p["id"] == canonical_id), None)

                if cat and cat != "all" and row["category"].lower() != cat:
                    continue
                if q:
                    haystack_parts = [
                        row["name"],
                        row["slug"],
                        row["category"],
                        row["tagline"],
                    ]
                    for p in prompts:
                        haystack_parts.extend([p["title"], p["summary"], p["prompt_body"]])
                        haystack_parts.extend(p["replaces_features"])
                    if q not in " ".join(haystack_parts).lower():
                        continue

                apps_out.append(
                    {
                        "id": int(row["id"]),
                        "slug": row["slug"],
                        "name": row["name"],
                        "category": row["category"],
                        "tagline": row["tagline"],
                        "monthly_cost": int(row["monthly_cost"]),
                        "website_domain": row["website_domain"],
                        "created_at": row["created_at"],
                        "prompt_count": prompt_count,
                        "total_score": total_score,
                        "total_votes": total_votes,
                        "canonical_mode": canonical_mode,
                        "canonical_prompt_id": canonical_id,
                        "canonical_prompt": (
                            {
                                "id": canonical_prompt["id"],
                                "title": canonical_prompt["title"],
                                "summary": canonical_prompt["summary"],
                                "score": canonical_prompt["score"],
                                "canonical_votes": canonical_prompt["canonical_votes"],
                                "canonical_source": canonical_prompt["canonical_source"],
                            }
                            if canonical_prompt
                            else None
                        ),
                    }
                )

            if sort == "prompts":
                apps_out.sort(key=lambda a: (a["prompt_count"], a["total_score"]), reverse=True)
            elif sort == "newest":
                apps_out.sort(key=lambda a: (a["created_at"], a["id"]), reverse=True)
            elif sort == "savings":
                apps_out.sort(key=lambda a: (a["monthly_cost"], a["total_score"]), reverse=True)
            else:  # popular
                apps_out.sort(key=lambda a: (a["total_score"], a["prompt_count"]), reverse=True)

            return {
                "apps": apps_out,
                "stats": {
                    "app_count": len(app_rows),
                    "prompt_count": total_prompts_all,
                    "vote_count": total_votes_all,
                    "monthly_savings": total_monthly_savings,
                },
                "categories": [
                    {"name": name, "count": count}
                    for name, count in sorted(all_categories.items(), key=lambda kv: (-kv[1], kv[0]))
                ],
            }

    def get_app(
        self,
        slug: str,
        *,
        prompt_sort: str = "top",
        voter_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM apps WHERE slug = ?", (slug,)).fetchone()
            if row is None:
                raise NotFoundError(f"App '{slug}' not found")
            prompts, canonical_id, canonical_mode = self._fetch_prompts_for_app_id(
                row, voter_id=voter_id
            )

            if prompt_sort == "newest":
                prompts.sort(key=lambda p: (p["created_at"], p["id"]), reverse=True)
            elif prompt_sort == "canonical":
                prompts.sort(
                    key=lambda p: (p["canonical_votes"], p["score"], p["upvotes"]),
                    reverse=True,
                )
            else:  # top
                prompts.sort(
                    key=lambda p: (p["score"], p["canonical_votes"], p["upvotes"], -p["id"]),
                    reverse=True,
                )

            canonical_prompt = next((p for p in prompts if p["id"] == canonical_id), None)
            alternatives = [p for p in prompts if p["id"] != canonical_id]

            return {
                "id": int(row["id"]),
                "slug": row["slug"],
                "name": row["name"],
                "category": row["category"],
                "tagline": row["tagline"],
                "monthly_cost": int(row["monthly_cost"]),
                "website_domain": row["website_domain"],
                "created_at": row["created_at"],
                "canonical_mode": canonical_mode,
                "canonical_prompt_id": canonical_id,
                "prompt_count": len(prompts),
                "total_score": sum(p["score"] for p in prompts),
                "canonical_prompt": canonical_prompt,
                "alternatives": alternatives,
                "prompts": prompts,
            }

    def create_app(
        self,
        *,
        name: str,
        category: str,
        tagline: str,
        monthly_cost: int = 0,
        website_domain: str = "",
        initial_prompt: dict[str, Any] | None = None,
        voter_id: str | None = None,
    ) -> dict[str, Any]:
        clean_name = name.strip()
        clean_tagline = tagline.strip()
        clean_category = category.strip() or "Productivity"
        if len(clean_name) < 2 or len(clean_name) > 60:
            raise ValidationError("App name must be between 2 and 60 characters.")
        if len(clean_tagline) < 6 or len(clean_tagline) > 180:
            raise ValidationError("Tagline must be between 6 and 180 characters.")
        if clean_category not in VALID_CATEGORIES:
            raise ValidationError(f"Category must be one of: {', '.join(VALID_CATEGORIES)}.")
        try:
            cost_int = max(0, min(9999, int(monthly_cost)))
        except (TypeError, ValueError) as exc:
            raise ValidationError("Monthly cost must be a whole number.") from exc

        slug = slugify(clean_name)
        now = _utc_now()
        with self._lock:
            existing = self._conn.execute("SELECT id FROM apps WHERE slug = ?", (slug,)).fetchone()
            if existing is not None:
                raise ConflictError(f"An app with slug '{slug}' already exists.")
            cur = self._conn.execute(
                """
                INSERT INTO apps (slug, name, category, tagline, monthly_cost, website_domain, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    slug,
                    clean_name,
                    clean_category,
                    clean_tagline,
                    cost_int,
                    website_domain.strip()[:120],
                    now,
                ),
            )
            self._conn.commit()
            _ = cur.lastrowid

            if initial_prompt and initial_prompt.get("prompt_body", "").strip():
                self.create_prompt(
                    app_slug=slug,
                    title=initial_prompt.get("title") or f"{clean_name} Replacement Prompt",
                    summary=initial_prompt.get("summary") or clean_tagline,
                    prompt_body=initial_prompt["prompt_body"],
                    target_model=initial_prompt.get("target_model", "Any LLM"),
                    replaces_features=initial_prompt.get("replaces_features", []),
                    author=initial_prompt.get("author", "community"),
                    voter_id=voter_id,
                )

            return self.get_app(slug, voter_id=voter_id)

    def create_prompt(
        self,
        *,
        app_slug: str,
        title: str,
        summary: str,
        prompt_body: str,
        target_model: str = "Any LLM",
        replaces_features: list[str] | str | None = None,
        author: str = "community",
        forked_from_id: int | None = None,
        voter_id: str | None = None,
    ) -> dict[str, Any]:
        clean_title = title.strip()
        clean_summary = summary.strip()
        clean_body = prompt_body.strip()
        clean_author = (author.strip() or "community")[:40]
        clean_model = target_model.strip() or "Any LLM"
        if clean_model not in VALID_MODELS:
            clean_model = "Any LLM"

        if len(clean_title) < 3 or len(clean_title) > 100:
            raise ValidationError("Prompt title must be between 3 and 100 characters.")
        if len(clean_summary) < 5 or len(clean_summary) > 220:
            raise ValidationError("Summary must be between 5 and 220 characters.")
        if len(clean_body) < 20 or len(clean_body) > 12000:
            raise ValidationError("Prompt text must be between 20 and 12,000 characters.")

        if isinstance(replaces_features, str):
            features = [f.strip() for f in replaces_features.split(",") if f.strip()]
        elif isinstance(replaces_features, list):
            features = [str(f).strip() for f in replaces_features if str(f).strip()]
        else:
            features = []
        features = features[:8]

        now = _utc_now()
        with self._lock:
            app_row = self._conn.execute("SELECT * FROM apps WHERE slug = ?", (app_slug,)).fetchone()
            if app_row is None:
                raise NotFoundError(f"App '{app_slug}' not found")
            app_id = int(app_row["id"])

            verified_fork_id: int | None = None
            if forked_from_id is not None:
                parent = self._conn.execute(
                    "SELECT id FROM prompts WHERE id = ? AND app_id = ?",
                    (int(forked_from_id), app_id),
                ).fetchone()
                if parent is not None:
                    verified_fork_id = int(parent["id"])

            cur = self._conn.execute(
                """
                INSERT INTO prompts (
                    app_id, title, summary, prompt_body, target_model,
                    replaces_features_json, author, forked_from_id, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    app_id,
                    clean_title,
                    clean_summary,
                    clean_body,
                    clean_model,
                    json.dumps(features),
                    clean_author,
                    verified_fork_id,
                    now,
                ),
            )
            prompt_id = int(cur.lastrowid)
            if voter_id:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO votes (prompt_id, voter_id, value, updated_at)
                    VALUES (?, ?, 1, ?)
                    """,
                    (prompt_id, voter_id, now),
                )
            self._conn.commit()
            app_payload = self.get_app(app_slug, voter_id=voter_id)
            created_prompt = next(p for p in app_payload["prompts"] if p["id"] == prompt_id)
            return {"prompt": created_prompt, "app": app_payload}

    def vote_prompt(
        self,
        *,
        prompt_id: int,
        voter_id: str,
        value: int,
    ) -> dict[str, Any]:
        if value not in (-1, 0, 1):
            raise ValidationError("Vote value must be -1, 0, or 1.")
        clean_voter = voter_id.strip()
        if not clean_voter:
            raise ValidationError("Voter ID is required.")

        now = _utc_now()
        with self._lock:
            row = self._conn.execute(
                """
                SELECT p.id, p.app_id, a.slug
                FROM prompts p
                JOIN apps a ON a.id = p.app_id
                WHERE p.id = ?
                """,
                (int(prompt_id),),
            ).fetchone()
            if row is None:
                raise NotFoundError(f"Prompt {prompt_id} not found")

            prev_app = self.get_app(row["slug"], voter_id=clean_voter)
            prev_canonical_id = prev_app["canonical_prompt_id"]

            existing = self._conn.execute(
                "SELECT value FROM votes WHERE prompt_id = ? AND voter_id = ?",
                (int(prompt_id), clean_voter),
            ).fetchone()

            if value == 0 or (existing is not None and int(existing["value"]) == value):
                self._conn.execute(
                    "DELETE FROM votes WHERE prompt_id = ? AND voter_id = ?",
                    (int(prompt_id), clean_voter),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO votes (prompt_id, voter_id, value, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(prompt_id, voter_id)
                    DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                    """,
                    (int(prompt_id), clean_voter, int(value), now),
                )
            self._conn.commit()

            updated_app = self.get_app(row["slug"], voter_id=clean_voter)
            updated_prompt = next(p for p in updated_app["prompts"] if p["id"] == int(prompt_id))
            return {
                "prompt": updated_prompt,
                "app": updated_app,
                "canonical_changed": updated_app["canonical_prompt_id"] != prev_canonical_id,
            }

    def toggle_canonical_endorsement(
        self,
        *,
        prompt_id: int,
        voter_id: str,
    ) -> dict[str, Any]:
        clean_voter = voter_id.strip()
        if not clean_voter:
            raise ValidationError("Voter ID is required.")

        now = _utc_now()
        with self._lock:
            row = self._conn.execute(
                """
                SELECT p.id, p.app_id, a.slug
                FROM prompts p
                JOIN apps a ON a.id = p.app_id
                WHERE p.id = ?
                """,
                (int(prompt_id),),
            ).fetchone()
            if row is None:
                raise NotFoundError(f"Prompt {prompt_id} not found")

            app_id = int(row["app_id"])
            prev_app = self.get_app(row["slug"], voter_id=clean_voter)
            prev_canonical_id = prev_app["canonical_prompt_id"]

            existing = self._conn.execute(
                "SELECT prompt_id FROM canonical_votes WHERE app_id = ? AND voter_id = ?",
                (app_id, clean_voter),
            ).fetchone()

            if existing is not None and int(existing["prompt_id"]) == int(prompt_id):
                self._conn.execute(
                    "DELETE FROM canonical_votes WHERE app_id = ? AND voter_id = ?",
                    (app_id, clean_voter),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO canonical_votes (app_id, prompt_id, voter_id, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(app_id, voter_id)
                    DO UPDATE SET prompt_id = excluded.prompt_id, updated_at = excluded.updated_at
                    """,
                    (app_id, int(prompt_id), clean_voter, now),
                )
            self._conn.commit()

            updated_app = self.get_app(row["slug"], voter_id=clean_voter)
            updated_prompt = next(p for p in updated_app["prompts"] if p["id"] == int(prompt_id))
            return {
                "prompt": updated_prompt,
                "app": updated_app,
                "canonical_changed": updated_app["canonical_prompt_id"] != prev_canonical_id,
            }

    def set_pinned_canonical(
        self,
        *,
        app_slug: str,
        prompt_id: int | None,
        voter_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            app_row = self._conn.execute("SELECT * FROM apps WHERE slug = ?", (app_slug,)).fetchone()
            if app_row is None:
                raise NotFoundError(f"App '{app_slug}' not found")
            app_id = int(app_row["id"])

            if prompt_id is not None:
                p_row = self._conn.execute(
                    "SELECT id FROM prompts WHERE id = ? AND app_id = ?",
                    (int(prompt_id), app_id),
                ).fetchone()
                if p_row is None:
                    raise NotFoundError(f"Prompt {prompt_id} not found for app '{app_slug}'")
                self._conn.execute(
                    "UPDATE apps SET pinned_canonical_prompt_id = ? WHERE id = ?",
                    (int(prompt_id), app_id),
                )
            else:
                self._conn.execute(
                    "UPDATE apps SET pinned_canonical_prompt_id = NULL WHERE id = ?",
                    (app_id,),
                )
            self._conn.commit()
            return self.get_app(app_slug, voter_id=voter_id)

    def increment_copy_count(self, prompt_id: int) -> dict[str, Any]:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE prompts SET copy_count = copy_count + 1 WHERE id = ?",
                (int(prompt_id),),
            )
            if cur.rowcount == 0:
                raise NotFoundError(f"Prompt {prompt_id} not found")
            self._conn.commit()
            row = self._conn.execute(
                "SELECT id, copy_count FROM prompts WHERE id = ?", (int(prompt_id),)
            ).fetchone()
            return {"id": int(row["id"]), "copy_count": int(row["copy_count"])}
