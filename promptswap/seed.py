"""Curated seed catalog of apps and multi-prompt replacements for PromptSwap."""

from __future__ import annotations

SEED_APPS: list[dict] = [
    {
        "slug": "grammarly",
        "name": "Grammarly",
        "category": "Writing",
        "tagline": "Real-time grammar, clarity, and tone editing without the browser extension.",
        "monthly_cost": 12,
        "website_domain": "grammarly.com",
        "prompts": [
            {
                "title": "Precision Editor with Tracked Diff",
                "summary": "Fixes grammar, tightens wordiness, and outputs an inline diff plus tone notes.",
                "target_model": "Any LLM",
                "author": "maya_lin",
                "replaces_features": ["Grammar check", "Tone detector", "Clarity rewrites", "Conciseness"],
                "initial_upvotes": 48,
                "initial_downvotes": 2,
                "initial_canonical_votes": 19,
                "copy_count": 312,
                "prompt_body": (
                    "Act as a senior copy editor replacing Grammarly Premium.\n\n"
                    "Target audience: {{audience}}\n"
                    "Desired tone: {{tone}}\n\n"
                    "Review the text below and return exactly three sections:\n"
                    "1. **Polished Version** — Preserve my voice and factual meaning while fixing grammar, punctuation, passive voice, and bloated phrasing.\n"
                    "2. **Key Edits (Diff)** — Bullet list of `before -> after` changes with a 5-word reason for each.\n"
                    "3. **Tone & Readability Score** — Grade level, perceived tone, and 1 suggestion if any sentence sounds robotic.\n\n"
                    "Text to edit:\n\"\"\"\n{{your_text}}\n\"\"\""
                ),
            },
            {
                "title": "Executive Bloat Stripper (30% Shorter)",
                "summary": "Cuts filler words and hedges for memos, PRs, and leadership emails.",
                "target_model": "Claude",
                "author": "devon_k",
                "replaces_features": ["Wordiness removal", "Active voice", "Executive tone"],
                "initial_upvotes": 44,
                "initial_downvotes": 3,
                "initial_canonical_votes": 11,
                "copy_count": 198,
                "prompt_body": (
                    "Rewrite the draft below to be at least 30% shorter without losing any decision, metric, or risk.\n\n"
                    "Rules:\n"
                    "- Lead with the bottom line in sentence 1.\n"
                    "- Replace weak hedging ('might', 'kind of', 'just wanted to') with plain verbs.\n"
                    "- Keep sentences under 22 words.\n"
                    "- Output ONLY the rewritten text, followed by a 1-line word-count reduction summary.\n\n"
                    "Draft:\n{{your_text}}"
                ),
            },
            {
                "title": "Natural Phrasing Coach for Non-Native Writers",
                "summary": "Turns stiff or literal phrasing into idiomatic, natural English while explaining why.",
                "target_model": "ChatGPT",
                "author": "sora_t",
                "replaces_features": ["Fluency", "Idiomatic phrasing", "Grammar explanations"],
                "initial_upvotes": 29,
                "initial_downvotes": 1,
                "initial_canonical_votes": 6,
                "copy_count": 134,
                "prompt_body": (
                    "You are a supportive English writing coach. Keep my intended meaning intact, but make the passage sound natural to a native speaker in a {{context}} setting.\n\n"
                    "Provide:\n"
                    "- **Natural Version**\n"
                    "- **3 Patterns to Learn**: Explain the 3 most useful phrasing improvements so I avoid repeating them.\n\n"
                    "My draft:\n{{your_text}}"
                ),
            },
        ],
    },
    {
        "slug": "calendly",
        "name": "Calendly",
        "category": "Productivity",
        "tagline": "Timezone-aware meeting scheduling and polite slot negotiation in seconds.",
        "monthly_cost": 10,
        "website_domain": "calendly.com",
        "prompts": [
            {
                "title": "Timezone-Smart Slot Negotiator",
                "summary": "Converts your raw availability into 3 crisp, timezone-translated options ready to send.",
                "target_model": "Any LLM",
                "author": "alex_r",
                "replaces_features": ["Timezone conversion", "Buffer rules", "Invite copy"],
                "initial_upvotes": 39,
                "initial_downvotes": 2,
                "initial_canonical_votes": 15,
                "copy_count": 245,
                "prompt_body": (
                    "Act as my scheduling assistant replacing Calendly.\n\n"
                    "My timezone: {{my_timezone}}\n"
                    "Guest timezone: {{guest_timezone}}\n"
                    "Meeting duration: {{duration_minutes}} minutes\n"
                    "My busy blocks / raw availability:\n{{availability_notes}}\n\n"
                    "Tasks:\n"
                    "1. Pick the 3 best non-overlapping slots with at least a 15-minute buffer around existing meetings, avoiding before 9:00 AM or after 5:30 PM in EITHER timezone.\n"
                    "2. Draft a concise, warm 4-line reply listing each slot in BOTH timezones.\n"
                    "3. Generate a ready-to-paste calendar invite title and 3-bullet agenda for {{meeting_topic}}."
                ),
            },
            {
                "title": "Async-First Meeting Deflector",
                "summary": "Decides if a meeting is actually needed and drafts either an async doc or a 15-min slot.",
                "target_model": "Claude",
                "author": "priya_m",
                "replaces_features": ["Routing forms", "Pre-meeting intake", "Time protection"],
                "initial_upvotes": 31,
                "initial_downvotes": 2,
                "initial_canonical_votes": 7,
                "copy_count": 141,
                "prompt_body": (
                    "Someone asked for a meeting with this message:\n\"\"\"\n{{request_message}}\n\"\"\"\n\n"
                    "1. Assess whether this can be resolved asynchronously.\n"
                    "2. Draft a polite reply offering either: (a) 3 crisp clarifying questions to resolve it async today, OR (b) two 15-minute slots from {{my_open_slots}} with a strict decision goal."
                ),
            },
            {
                "title": "Multi-Party Group Poll Synthesizer",
                "summary": "Reconciles messy Slack/email availability from 3–6 people into the single winning time.",
                "target_model": "Gemini",
                "author": "jordan_v",
                "replaces_features": ["Group polls", "Conflict detection", "Timezone matrix"],
                "initial_upvotes": 22,
                "initial_downvotes": 1,
                "initial_canonical_votes": 4,
                "copy_count": 88,
                "prompt_body": (
                    "Parse the messy group availability below, normalize every person into {{primary_timezone}}, and output:\n"
                    "1. A markdown grid showing who can make each candidate window.\n"
                    "2. The #1 winning slot (and #2 backup) with zero conflicts.\n"
                    "3. A 2-sentence confirmation message mentioning every participant's local time.\n\n"
                    "Availability thread:\n{{thread_paste}}"
                ),
            },
        ],
    },
    {
        "slug": "ynab",
        "name": "YNAB",
        "category": "Finance",
        "tagline": "Zero-based monthly budgeting, CSV expense triage, and cash-flow guardrails.",
        "monthly_cost": 14,
        "website_domain": "ynab.com",
        "prompts": [
            {
                "title": "Zero-Based Monthly Budget Allocator",
                "summary": "Assigns every dollar of take-home pay across essentials, sinking funds, and goals.",
                "target_model": "Any LLM",
                "author": "samira_c",
                "replaces_features": ["Zero-based budgeting", "Sinking funds", "Category targets"],
                "initial_upvotes": 52,
                "initial_downvotes": 3,
                "initial_canonical_votes": 21,
                "copy_count": 370,
                "prompt_body": (
                    "Act as a zero-based personal finance planner replacing YNAB.\n\n"
                    "Monthly net income: {{monthly_income}}\n"
                    "Fixed bills: {{fixed_bills}}\n"
                    "Debt / savings goals: {{goals}}\n"
                    "Upcoming irregular expenses (next 12 months): {{irregular_expenses}}\n\n"
                    "Build a strict zero-based budget table where EVERY dollar is assigned (Remaining Unassigned = $0):\n"
                    "- Group into: Immediate Obligations, True Expenses (monthly sinking funds), Debt/Savings, and Guilt-Free Fun.\n"
                    "- Show % of income per group.\n"
                    "- Flag any category exceeding healthy benchmarks and propose 2 concrete rebalancing moves."
                ),
            },
            {
                "title": "Bank CSV Categorizer & Leak Hunter",
                "summary": "Turns raw bank/card CSV exports into categorized spending totals and recurring leaks.",
                "target_model": "ChatGPT",
                "author": "marcus_b",
                "replaces_features": ["Auto-categorization", "Spending trends", "Subscription audit"],
                "initial_upvotes": 41,
                "initial_downvotes": 1,
                "initial_canonical_votes": 9,
                "copy_count": 229,
                "prompt_body": (
                    "I am pasting raw bank/credit card transactions (CSV or table). Categorize every row into standard budget buckets (Housing, Groceries, Dining, Transport, Subscriptions, Shopping, Health, Misc).\n\n"
                    "Output:\n"
                    "1. Category totals sorted highest to lowest with % of spend.\n"
                    "2. Recurring charges / subscriptions detected with annualized cost.\n"
                    "3. Top 3 realistic 'spending leaks' I could cut next month without feeling deprived.\n\n"
                    "Transactions:\n{{csv_data}}"
                ),
            },
            {
                "title": "Paycheck-to-Paycheck Cashflow Buffer Plan",
                "summary": "Sequences bill due dates against paydays so checking never dips below your floor.",
                "target_model": "Claude",
                "author": "nina_w",
                "replaces_features": ["Age of money", "Bill calendar", "Cashflow forecast"],
                "initial_upvotes": 24,
                "initial_downvotes": 0,
                "initial_canonical_votes": 5,
                "copy_count": 102,
                "prompt_body": (
                    "Map my paydays ({{pay_schedule}}) against my bill due dates ({{bills_with_dates}}) starting from current checking balance {{starting_balance}}.\n"
                    "Produce a chronological 30-day cashflow ledger highlighting the lowest balance day and how much I can safely sweep to savings to build a 1-month buffer."
                ),
            },
        ],
    },
    {
        "slug": "duolingo",
        "name": "Duolingo",
        "category": "Learning",
        "tagline": "Interactive, adaptive language practice with real dialogue and instant grammar feedback.",
        "monthly_cost": 7,
        "website_domain": "duolingo.com",
        "prompts": [
            {
                "title": "Adaptive Spaced-Repetition Language Tutor",
                "summary": "Runs interactive 10-turn drills calibrated to your CEFR level and re-tests mistakes.",
                "target_model": "Any LLM",
                "author": "elena_g",
                "replaces_features": ["Adaptive drills", "Mistake review", "Translation practice"],
                "initial_upvotes": 45,
                "initial_downvotes": 2,
                "initial_canonical_votes": 17,
                "copy_count": 290,
                "prompt_body": (
                    "Be my interactive {{target_language}} tutor (replacing Duolingo). My current level is {{cefr_level}} and my goal is {{learning_goal}}.\n\n"
                    "Session loop (run ONE exercise per message and wait for my reply):\n"
                    "- Alternate between: (a) fill-in-the-blank in context, (b) translate a practical everyday sentence, and (c) short 2-line reply to a native prompt.\n"
                    "- After each answer, grade me (Exact / Natural / Needs Fix), explain grammar in <= 2 crisp lines, and log any missed word to re-test 3 turns later.\n"
                    "- Keep score out of 10 and increase difficulty if I get 3 right in a row.\n\n"
                    "Start Turn 1 now."
                ),
            },
            {
                "title": "Real-World Café & Travel Roleplay Partner",
                "summary": "Stays completely in-character in your target language with a discreet coaching footnote.",
                "target_model": "ChatGPT",
                "author": "leo_f",
                "replaces_features": ["Conversation roleplay", "Vocabulary immersion", "Speaking prep"],
                "initial_upvotes": 37,
                "initial_downvotes": 1,
                "initial_canonical_votes": 10,
                "copy_count": 184,
                "prompt_body": (
                    "Roleplay a native {{target_language}} speaker in this scenario: {{scenario}} (e.g., ordering espresso in Rome or checking into a ryokan).\n\n"
                    "Format every turn as:\n"
                    "1. **In-Character Reply** in {{target_language}} (2-3 natural sentences).\n"
                    "2. **Coach Note** (brief English): gentle correction of my last message + 1 native phrasing upgrade.\n\n"
                    "Open the scene now."
                ),
            },
            {
                "title": "Grammar Mistake Deep-Dive & Mini-Quiz",
                "summary": "Explains one tricky grammar rule with clear contrasts and a 5-question check.",
                "target_model": "Gemini",
                "author": "hana_k",
                "replaces_features": ["Grammar guidebooks", "Targeted quizzes", "Pattern drills"],
                "initial_upvotes": 19,
                "initial_downvotes": 1,
                "initial_canonical_votes": 3,
                "copy_count": 76,
                "prompt_body": (
                    "Teach me {{grammar_topic}} in {{target_language}} as if I am at level {{cefr_level}}.\n"
                    "1. Give the core mental model in 3 sentences.\n"
                    "2. Show 4 contrasting example pairs (common mistake vs. native phrasing).\n"
                    "3. Quiz me one question at a time (5 total) before giving the answer."
                ),
            },
        ],
    },
    {
        "slug": "notion-ai",
        "name": "Notion AI",
        "category": "Productivity",
        "tagline": "Turn messy notes and transcripts into clean PRDs, action trackers, and structured docs.",
        "monthly_cost": 10,
        "website_domain": "notion.so",
        "prompts": [
            {
                "title": "Meeting Transcript to Action Plan & Decisions",
                "summary": "Extracts owners, deadlines, open questions, and a 5-bullet exec recap from raw notes.",
                "target_model": "Any LLM",
                "author": "tomas_h",
                "replaces_features": ["AI meeting notes", "Action extraction", "Decision log"],
                "initial_upvotes": 43,
                "initial_downvotes": 1,
                "initial_canonical_votes": 16,
                "copy_count": 264,
                "prompt_body": (
                    "Transform the raw meeting notes/transcript below into a crisp workspace doc:\n\n"
                    "## TL;DR\n- Max 3 bullets summarizing outcomes (not play-by-play).\n\n"
                    "## Decisions Made\n- Bullet list with rationale and decision owner.\n\n"
                    "## Action Items\n| Owner | Task | Due Date | Dependency |\n\n"
                    "## Open Risks & Unresolved Questions\n- List anything explicitly deferred or ambiguous.\n\n"
                    "Do NOT invent dates or owners; write `TBD` if unstated.\n\n"
                    "Raw notes:\n{{meeting_notes}}"
                ),
            },
            {
                "title": "Braindump to Structured One-Page PRD",
                "summary": "Converts scattered bullets into Problem, Goals, Non-Goals, User Flows, and Success Metrics.",
                "target_model": "Claude",
                "author": "claire_d",
                "replaces_features": ["Doc drafting", "Template scaffolding", "Spec clarity"],
                "initial_upvotes": 34,
                "initial_downvotes": 2,
                "initial_canonical_votes": 8,
                "copy_count": 173,
                "prompt_body": (
                    "Convert my rough feature notes into a tight, engineering-ready 1-page PRD.\n"
                    "Sections: Problem Statement, Target User, Scope (In vs. Out), Core User Flow (numbered steps), Edge Cases, and Measurable Success Criteria.\n"
                    "Call out the top 3 assumptions that need validation before building.\n\n"
                    "Rough notes:\n{{feature_notes}}"
                ),
            },
            {
                "title": "Weekly Status Rollup from Daily Logs",
                "summary": "Synthesizes scattered daily standup logs into Shipped, In Progress, and Blocked.",
                "target_model": "Any LLM",
                "author": "omar_s",
                "replaces_features": ["Weekly digests", "Team updates", "Blocker tracking"],
                "initial_upvotes": 21,
                "initial_downvotes": 0,
                "initial_canonical_votes": 4,
                "copy_count": 95,
                "prompt_body": (
                    "Synthesize these daily notes for team {{team_name}} into a scannable weekly update:\n"
                    "- **Shipped** (impact first)\n"
                    "- **In Progress** (% or milestone)\n"
                    "- **Blocked / Needs Decision** (tag who can unblock)\n\n"
                    "Daily notes:\n{{daily_logs}}"
                ),
            },
        ],
    },
    {
        "slug": "linear",
        "name": "Linear",
        "category": "Dev Tools",
        "tagline": "Issue triage, bug-to-ticket structuring, and sprint estimation without heavy PM overhead.",
        "monthly_cost": 8,
        "website_domain": "linear.app",
        "prompts": [
            {
                "title": "Bug Report to Scoped Engineering Ticket",
                "summary": "Turns vague user complaints or Slack threads into repro steps, root-cause hypotheses, and acceptance tests.",
                "target_model": "Claude",
                "author": "kai_n",
                "replaces_features": ["Issue templates", "Triage labels", "Acceptance criteria"],
                "initial_upvotes": 36,
                "initial_downvotes": 1,
                "initial_canonical_votes": 14,
                "copy_count": 215,
                "prompt_body": (
                    "Convert the raw bug report below into a clean engineering issue.\n\n"
                    "Output Markdown with:\n"
                    "- **Title**: Imperative, <= 70 chars\n"
                    "- **Severity & Suggested Labels**: (`P0`–`P3`, area)\n"
                    "- **Expected vs. Actual Behavior**\n"
                    "- **Reproduction Steps** (list missing info under *Questions for Reporter* if unclear)\n"
                    "- **Likely Root Cause Areas** (top 2 hypotheses for {{tech_stack}})\n"
                    "- **Definition of Done / Regression Test Checklist**\n\n"
                    "Raw report:\n{{bug_report}}"
                ),
            },
            {
                "title": "Backlog Triage & Effort/Impact Matrix",
                "summary": "Scores a list of raw tasks by user impact, eng effort, and dependency order.",
                "target_model": "Any LLM",
                "author": "rachel_p",
                "replaces_features": ["Priority scoring", "Cycle planning", "Dependency mapping"],
                "initial_upvotes": 27,
                "initial_downvotes": 2,
                "initial_canonical_votes": 6,
                "copy_count": 119,
                "prompt_body": (
                    "Given our sprint goal ({{sprint_goal}}) and team capacity ({{eng_days}} engineering days), triage this backlog:\n"
                    "{{backlog_items}}\n\n"
                    "Return a prioritized table with: Rank, Item, Effort (S/M/L), Impact (High/Med/Low), Dependencies, and Cut/Keep recommendation."
                ),
            },
        ],
    },
    {
        "slug": "zapier",
        "name": "Zapier",
        "category": "Automation",
        "tagline": "Replace brittle paid Zaps with zero-dependency scripts and instant data transformers.",
        "monthly_cost": 20,
        "website_domain": "zapier.com",
        "prompts": [
            {
                "title": "Natural Language to Zero-Dep Webhook Script",
                "summary": "Generates a self-contained Python or Node script with retries, logging, and cron/webhook setup.",
                "target_model": "Claude",
                "author": "liam_o",
                "replaces_features": ["Webhook triggers", "API glue", "Retry handling"],
                "initial_upvotes": 47,
                "initial_downvotes": 2,
                "initial_canonical_votes": 18,
                "copy_count": 281,
                "prompt_body": (
                    "Replace a Zapier workflow with a clean, single-file {{runtime}} script (prefer standard library only).\n\n"
                    "Trigger: {{trigger_event}}\n"
                    "Transform: {{transform_logic}}\n"
                    "Destination: {{destination_action}}\n\n"
                    "Requirements:\n"
                    "1. Read all secrets from environment variables (never hardcode).\n"
                    "2. Include exponential backoff retry (max 3 attempts) and idempotency key handling.\n"
                    "3. Provide a 1-command local dry-run test and a sample GitHub Actions / cron schedule."
                ),
            },
            {
                "title": "Messy Spreadsheet & JSON Transformer",
                "summary": "Cleans, deduplicates, and reshapes pasted tabular data or generates exact Excel/Sheets formulas.",
                "target_model": "Any LLM",
                "author": "zoe_q",
                "replaces_features": ["Formatter by Zapier", "CSV cleanup", "Field mapping"],
                "initial_upvotes": 26,
                "initial_downvotes": 1,
                "initial_canonical_votes": 5,
                "copy_count": 127,
                "prompt_body": (
                    "Transform the data below according to this rule: {{transformation_rule}}.\n\n"
                    "Return:\n"
                    "1. The cleaned output in {{output_format}} (CSV / JSON / Markdown table).\n"
                    "2. A reusable Google Sheets formula OR 10-line Python snippet so I can re-run this deterministically anytime.\n\n"
                    "Input data:\n{{input_data}}"
                ),
            },
        ],
    },
    {
        "slug": "headspace",
        "name": "Headspace",
        "category": "Wellness",
        "tagline": "Personalized guided breathing, focus resets, and stress unwind sessions on demand.",
        "monthly_cost": 13,
        "website_domain": "headspace.com",
        "prompts": [
            {
                "title": "Custom 5-Minute Paced Breathing & Reset Script",
                "summary": "Crafts a calm, timed breathing and grounding session matched to your exact current state.",
                "target_model": "Any LLM",
                "author": "maya_lin",
                "replaces_features": ["Guided meditation", "Breathing timer cues", "SOS stress reset"],
                "initial_upvotes": 33,
                "initial_downvotes": 1,
                "initial_canonical_votes": 12,
                "copy_count": 162,
                "prompt_body": (
                    "Guide me through a {{minutes}}-minute calm reset tailored to how I feel right now: {{current_state}}.\n\n"
                    "Style: Grounded, secular, unhurried (no clichés). Include explicit breath counts (e.g., inhale 4s, hold 2s, exhale 6s) and `[pause 8s]` markers so I can read slowly or play via voice mode."
                ),
            },
            {
                "title": "Evening Cognitive Unwind & Worry Dump",
                "summary": "Guides a 3-step reflection to park unfinished work thoughts before sleep.",
                "target_model": "ChatGPT",
                "author": "ben_c",
                "replaces_features": ["Sleep wind-down", "Mindful journaling", "Thought parking"],
                "initial_upvotes": 25,
                "initial_downvotes": 1,
                "initial_canonical_votes": 5,
                "copy_count": 108,
                "prompt_body": (
                    "Help me close out my day and clear mental clutter before sleep.\n"
                    "Ask me ONE gentle question at a time (3 questions total):\n"
                    "1. What open loops are still buzzing in my head?\n"
                    "2. Which single item actually matters tomorrow morning?\n"
                    "3. One small win from today worth acknowledging.\n"
                    "After my 3rd reply, summarize my 'Tomorrow Parking Lot' in 3 bullets and close with a 60-second body-scan cue."
                ),
            },
        ],
    },
]
