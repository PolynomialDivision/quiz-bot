-- Migration 1 (mxbot_common::sqlite): the tables and indexes as the image before numbered
-- migrations left them (its 001 to 005 and the columns it added in Rust), written as SQLite keeps
-- them. On a database of that image it changes nothing (IF NOT EXISTS); on an empty one it
-- creates the same. That image also brought older databases up to date and filled the columns
-- it added (category_group, normalized_text, round totals) at every start; it did so for every
-- database it opened, and the bot writes those columns itself since.
--
-- A database no image brought up to date lacks `questions.normalized_text` or the TriviaQA
-- columns: the indexes on them fail, and this migration leaves the database as it was.

CREATE TABLE IF NOT EXISTS players (
    user_id       TEXT PRIMARY KEY,
    display_name  TEXT,
    first_seen_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    last_seen_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS rounds (
    id                         INTEGER PRIMARY KEY,
    room_id                    TEXT    NOT NULL,
    started_at                 TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ended_at                   TEXT,
    n_questions_planned        INTEGER NOT NULL,
    n_questions_actual         INTEGER,
    triggered_by               TEXT    NOT NULL,
    config_answer_timeout      INTEGER,
    config_questions_per_round INTEGER,
    config_timezone            TEXT,
    config_category_id         INTEGER,
    config_difficulty          TEXT
);

-- normalized_text: the near-duplicate form of question_text (db::normalize_question_text)
CREATE TABLE IF NOT EXISTS questions (
    id                  INTEGER PRIMARY KEY,
    round_id            INTEGER NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
    question_num        INTEGER NOT NULL,
    matrix_event_id     TEXT,
    category            TEXT    NOT NULL,
    category_group      TEXT,
    difficulty          TEXT    NOT NULL,
    question_text       TEXT    NOT NULL,
    choices             TEXT    NOT NULL,   -- JSON array ["a","b","c","d"]
    correct_index       INTEGER NOT NULL,
    correct_answer_text TEXT    NOT NULL,
    asked_at            TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    answer_timeout_secs INTEGER NOT NULL,
    n_answers_received  INTEGER,
    n_correct           INTEGER,
    n_wrong             INTEGER
, normalized_text TEXT);

CREATE TABLE IF NOT EXISTS answers (
    id             INTEGER PRIMARY KEY,
    question_id    INTEGER NOT NULL REFERENCES questions(id) ON DELETE CASCADE,
    round_id       INTEGER NOT NULL,
    user_id        TEXT    NOT NULL,
    choice_index   INTEGER NOT NULL,
    is_correct     INTEGER NOT NULL,   -- 0/1
    source         TEXT    NOT NULL DEFAULT 'unknown',
    submitted_at   TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    changed_answer INTEGER NOT NULL DEFAULT 0,   -- 0/1
    UNIQUE (question_id, user_id)
);

CREATE TABLE IF NOT EXISTS round_scores (
    round_id      INTEGER NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
    user_id       TEXT    NOT NULL,
    correct_count INTEGER NOT NULL DEFAULT 0,
    total_count   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (round_id, user_id)
);

CREATE TABLE IF NOT EXISTS bot_kv (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_answers_user_id   ON answers (user_id);
CREATE INDEX IF NOT EXISTS idx_answers_round_id  ON answers (round_id);
CREATE INDEX IF NOT EXISTS idx_answers_correct   ON answers (user_id, is_correct);
CREATE INDEX IF NOT EXISTS idx_answers_speed     ON answers (question_id, submitted_at);
CREATE INDEX IF NOT EXISTS idx_questions_round   ON questions (round_id);
CREATE INDEX IF NOT EXISTS idx_questions_text    ON questions (question_text);
CREATE INDEX IF NOT EXISTS idx_round_scores_user ON round_scores (user_id);
CREATE INDEX IF NOT EXISTS idx_rounds_started    ON rounds (started_at);

-- the monthly leaderboard's delivery
CREATE TABLE IF NOT EXISTS monthly_leaderboard_posts (
    period          TEXT PRIMARY KEY, -- YYYY-MM in the configured timezone
    transaction_id  TEXT NOT NULL,
    claimed_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    posted_at       TEXT,
    matrix_event_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_questions_recent
    ON questions (asked_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_questions_normalized ON questions (normalized_text);

-- A local corpus of TriviaQA question/answer pairs, ingested once (src/triviaqa.rs); the LLM
-- classifies a row (category_group, difficulty, distractors) the first time it is sampled.
-- generation_version: which prompt classified it (older ones are classified again);
-- rejected_reason: found unsuitable, never served. Not gameplay history: !resetstats keeps it.
CREATE TABLE IF NOT EXISTS triviaqa_pool (
    id                       INTEGER PRIMARY KEY,
    question_text            TEXT    NOT NULL UNIQUE,
    normalized_text          TEXT    NOT NULL,
    correct_answer           TEXT    NOT NULL,
    aliases                  TEXT    NOT NULL DEFAULT '[]', -- JSON array
    category_group           TEXT,                          -- one of fetcher::CATEGORY_GROUPS; NULL until classified
    difficulty               TEXT,                          -- "easy" | "medium" | "hard"; NULL until classified
    distractors              TEXT,                          -- JSON array; NULL until generated
    distractors_generated_at TEXT,
    imported_at              TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
, generation_version INTEGER, rejected_reason TEXT);

CREATE INDEX IF NOT EXISTS idx_triviaqa_pool_normalized ON triviaqa_pool (normalized_text);
CREATE INDEX IF NOT EXISTS idx_triviaqa_pool_ready
                 ON triviaqa_pool (generation_version, category_group, difficulty);
