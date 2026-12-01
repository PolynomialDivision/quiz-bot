//! A database as the image before the update left it, in each form it can have in production,
//! opened and read by the bot. The tables are written as SQLite keeps them (`sqlite_master`)
//! after that image created them, or after it brought an older database up to date.

use std::{collections::HashMap, path::Path};

use chrono::{Duration, Utc};
use rusqlite::Connection;

use crate::db::{self, QuestionParams, RoundParams};

const PLAYERS: &str = "CREATE TABLE players (
    user_id       TEXT PRIMARY KEY,
    display_name  TEXT,
    first_seen_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    last_seen_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
)";

const ROUNDS: &str = "CREATE TABLE rounds (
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
)";

/// `questions` up to `category`; then `category_group` in a database created with it.
const QUESTIONS_UP_TO_CATEGORY: &str = "CREATE TABLE questions (
    id                  INTEGER PRIMARY KEY,
    round_id            INTEGER NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
    question_num        INTEGER NOT NULL,
    matrix_event_id     TEXT,
    category            TEXT    NOT NULL,";

const CATEGORY_GROUP: &str = "
    category_group      TEXT,";

const QUESTIONS_FROM_DIFFICULTY: &str = "
    difficulty          TEXT    NOT NULL,
    question_text       TEXT    NOT NULL,
    choices             TEXT    NOT NULL,   -- JSON array [\"a\",\"b\",\"c\",\"d\"]
    correct_index       INTEGER NOT NULL,
    correct_answer_text TEXT    NOT NULL,
    asked_at            TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    answer_timeout_secs INTEGER NOT NULL,
    n_answers_received  INTEGER,
    n_correct           INTEGER,
    n_wrong             INTEGER
";

const ANSWERS: &str = "CREATE TABLE answers (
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
)";

const ROUND_SCORES: &str = "CREATE TABLE round_scores (
    round_id      INTEGER NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
    user_id       TEXT    NOT NULL,
    correct_count INTEGER NOT NULL DEFAULT 0,
    total_count   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (round_id, user_id)
)";

const BOT_KV: &str = "CREATE TABLE bot_kv (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
)";

const MONTHLY_LEADERBOARD_POSTS: &str = "CREATE TABLE monthly_leaderboard_posts (
    period          TEXT PRIMARY KEY, -- YYYY-MM in the configured timezone
    transaction_id  TEXT NOT NULL,
    claimed_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    posted_at       TEXT,
    matrix_event_id TEXT
)";

const TRIVIAQA_POOL: &str = "CREATE TABLE triviaqa_pool (
    id                       INTEGER PRIMARY KEY,
    question_text            TEXT    NOT NULL UNIQUE,
    normalized_text          TEXT    NOT NULL,
    correct_answer           TEXT    NOT NULL,
    aliases                  TEXT    NOT NULL DEFAULT '[]', -- JSON array
    category_group           TEXT,                          -- one of fetcher::CATEGORY_GROUPS; NULL until classified
    difficulty               TEXT,                          -- \"easy\" | \"medium\" | \"hard\"; NULL until classified
    distractors              TEXT,                          -- JSON array; NULL until generated
    distractors_generated_at TEXT,
    imported_at              TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
, generation_version INTEGER, rejected_reason TEXT)";

const INDEXES: &str = "
CREATE INDEX idx_answers_user_id   ON answers (user_id);
CREATE INDEX idx_answers_round_id  ON answers (round_id);
CREATE INDEX idx_answers_correct   ON answers (user_id, is_correct);
CREATE INDEX idx_answers_speed     ON answers (question_id, submitted_at);
CREATE INDEX idx_questions_round   ON questions (round_id);
CREATE INDEX idx_questions_text    ON questions (question_text);
CREATE INDEX idx_round_scores_user ON round_scores (user_id);
CREATE INDEX idx_rounds_started    ON rounds (started_at);
CREATE INDEX idx_questions_recent
    ON questions (asked_at DESC, id DESC);
CREATE INDEX idx_questions_normalized ON questions (normalized_text);
CREATE INDEX idx_triviaqa_pool_normalized ON triviaqa_pool (normalized_text);
CREATE INDEX idx_triviaqa_pool_ready
                 ON triviaqa_pool (generation_version, category_group, difficulty);
";

/// Where a database in production can come from.
#[derive(Clone, Copy, Debug)]
enum Created {
    /// by the image before the update (or since June 2026)
    ByTheImageBefore,
    /// before `questions.category_group` (June 2026), brought up to date by the image before
    BeforeCategoryGroups,
}

fn tables(created: Created) -> String {
    let questions = match created {
        Created::ByTheImageBefore => format!(
            "{QUESTIONS_UP_TO_CATEGORY}{CATEGORY_GROUP}{QUESTIONS_FROM_DIFFICULTY}, normalized_text TEXT)"
        ),
        Created::BeforeCategoryGroups => format!(
            "{QUESTIONS_UP_TO_CATEGORY}{QUESTIONS_FROM_DIFFICULTY}, category_group TEXT, normalized_text TEXT)"
        ),
    };
    format!(
        "{PLAYERS};\n{ROUNDS};\n{questions};\n{ANSWERS};\n{ROUND_SCORES};\n{BOT_KV};\n\
         {MONTHLY_LEADERBOARD_POSTS};\n{TRIVIAQA_POOL};\n{INDEXES}"
    )
}

/// Yesterday's round of two questions, finished; a round begun five minutes ago whose first
/// question is running; last month's leaderboard posted; a TriviaQA pool of three, one ready,
/// one rejected, one unclassified.
const ROWS: &str = "
INSERT INTO players (user_id, display_name) VALUES ('@alice:example.org', 'Alice'),
    ('@bob:example.org', NULL);
INSERT INTO rounds (id, room_id, started_at, ended_at, n_questions_planned, n_questions_actual,
                    triggered_by)
    VALUES (3, '!quiz:example.org', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day'),
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day', '+3 minutes'), 2, 2, 'schedule'),
           (4, '!quiz:example.org', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-5 minutes'), NULL, 2,
            NULL, '@alice:example.org');
INSERT INTO questions (id, round_id, question_num, matrix_event_id, category, category_group,
                       difficulty, question_text, choices, correct_index, correct_answer_text,
                       asked_at, answer_timeout_secs, n_answers_received, n_correct, n_wrong,
                       normalized_text)
    VALUES (5, 3, 1, '$q1', 'Science: Computers', 'Science', 'easy', 'Which planet is red?',
            '[\"Mars\",\"Venus\",\"Earth\",\"Jupiter\"]', 0, 'Mars',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day'), 30, 2, 1, 1,
            'which planet is red'),
           (6, 3, 2, '$q2', 'History', 'History', 'medium', 'Who built the pyramids?',
            '[\"Egyptians\",\"Romans\",\"Vikings\",\"Celts\"]', 0, 'Egyptians',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day', '+1 minute'), 30, 1, 1, 0,
            'who built the pyramids'),
           (7, 4, 1, '$running', 'Geography', 'Geography', 'hard', 'Where is Laos?',
            '[\"Asia\",\"Africa\",\"Europe\",\"Oceania\"]', 0, 'Asia',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-4 minutes'), 30, NULL, NULL, NULL,
            'where is laos');
INSERT INTO answers (id, question_id, round_id, user_id, choice_index, is_correct, source,
                     submitted_at, changed_answer)
    VALUES (8, 5, 3, '@alice:example.org', 0, 1, 'reaction',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day', '+4 seconds'), 0),
           (9, 5, 3, '@bob:example.org', 1, 0, 'text',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day', '+9 seconds'), 1),
           (10, 6, 3, '@alice:example.org', 0, 1, 'reaction',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day', '+65 seconds'), 0),
           (11, 7, 4, '@bob:example.org', 0, 1, 'reaction',
            strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-4 minutes', '+5 seconds'), 0);
INSERT INTO round_scores (round_id, user_id, correct_count, total_count)
    VALUES (3, '@alice:example.org', 2, 2), (3, '@bob:example.org', 0, 2);
INSERT INTO bot_kv (key, value) VALUES ('triviaqa_ingested:https://example.org/qa.json', 'done');
INSERT INTO monthly_leaderboard_posts (period, transaction_id, posted_at, matrix_event_id)
    VALUES ('2026-10', 'monthly-2026-10', '2026-11-01T09:00:00.000Z', '$board');
INSERT INTO triviaqa_pool (id, question_text, normalized_text, correct_answer, aliases,
                           category_group, difficulty, distractors, generation_version,
                           rejected_reason)
    VALUES (1, 'Who wrote Hamlet?', 'who wrote hamlet', 'Shakespeare', '[\"Bard\"]',
            'Entertainment', 'easy', '[\"Marlowe\",\"Jonson\",\"Bacon\"]', 2, NULL),
           (2, 'What is 2+2?', 'what is 22', '4', '[]', 'Science', 'easy', NULL, 2, 'too easy'),
           (3, 'Capital of Peru?', 'capital of peru', 'Lima', '[]', NULL, NULL, NULL, NULL,
            NULL);
";

/// A directory of its own for a test's database, removed when it is dropped.
pub(crate) struct TempDir(std::path::PathBuf);

impl TempDir {
    pub(crate) fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "quiz-stored-db-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The database file `path` as the image before left it, created as `created`.
fn left_by_the_image_before(path: &Path, created: Created) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(&tables(created)).unwrap();
    conn.execute_batch(ROWS).unwrap();
}

/// What the bot reads from its database, in a line each.
async fn what_the_bot_reads(db: &db::Db) -> Vec<String> {
    let mut read = vec![
        format!("finished rounds: {}", db.round_count().await.unwrap()),
        format!("questions: {}", db.question_count().await.unwrap()),
    ];
    for entry in db.leaderboard().await.unwrap() {
        read.push(format!(
            "leaderboard: {} {:?} {}/{} in {}",
            entry.user_id,
            entry.display_name,
            entry.total_correct,
            entry.total_questions,
            entry.rounds_played
        ));
    }
    let alice = db.user_stats("@alice:example.org").await.unwrap().unwrap();
    read.push(format!(
        "alice: {}/{} in {}",
        alice.total_correct, alice.total_questions, alice.rounds_played
    ));
    let mut names: Vec<_> = db
        .player_display_names()
        .await
        .unwrap()
        .into_iter()
        .collect();
    names.sort();
    read.push(format!("names: {names:?}"));
    let unfinished = db.unfinished_rounds("!quiz:example.org").await.unwrap();
    read.push(format!(
        "unfinished: {:?}",
        unfinished.iter().map(|r| r.id).collect::<Vec<_>>()
    ));
    read.push(format!(
        "evaluated in 3 and 4: {} {}",
        db.evaluated_questions(3).await.unwrap(),
        db.evaluated_questions(4).await.unwrap()
    ));
    let running = db.running_question(4).await.unwrap().unwrap();
    read.push(format!(
        "running: {} {} {} {:?} {} {}",
        running.id,
        running.question_num,
        running.matrix_event_id,
        running.choices,
        running.correct_index,
        running.correct_answer_text
    ));
    read.push(format!(
        "so far in 4: {:?}",
        db.round_scores_so_far(4).await.unwrap()
    ));
    read.push(format!(
        "recently asked: {} {}",
        db.question_recently_asked("Which planet is RED", 7)
            .await
            .unwrap(),
        db.question_recently_asked("Where is Peru?", 7)
            .await
            .unwrap()
    ));
    read.push(format!(
        "groups: {:?}",
        db.recent_category_groups(5).await.unwrap()
    ));
    let mut counts = db.category_group_counts().await.unwrap();
    counts.sort();
    read.push(format!("group counts: {counts:?}"));
    let month = db
        .monthly_leaderboard(Utc::now() - Duration::days(2), Utc::now())
        .await
        .unwrap();
    read.push(format!(
        "two days: {:?}",
        month
            .iter()
            .map(|e| (e.user_id.as_str(), e.total_correct, e.total_questions))
            .collect::<Vec<_>>()
    ));
    read.push(format!(
        "boards posted: {} {}",
        db.monthly_post_done("2026-10").await.unwrap(),
        db.monthly_post_done("2026-11").await.unwrap()
    ));
    let mut categories: Vec<String> = db
        .category_stats()
        .await
        .unwrap()
        .into_iter()
        .map(|c| {
            format!(
                "category: {} asked {} answers {}",
                c.category, c.questions_asked, c.total_answers
            )
        })
        .collect();
    categories.sort();
    read.extend(categories);
    read.push(format!(
        "alice's speed: {:?}",
        db.user_speed("@alice:example.org")
            .await
            .unwrap()
            .map(|(secs, n)| (secs.round(), n))
    ));
    read.push(format!("pool: {}", db.triviaqa_pool_count().await.unwrap()));
    read.push(format!(
        "unclassified: {:?}",
        db.triviaqa_unclassified(2, 10)
            .await
            .unwrap()
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>()
    ));
    read.push(format!(
        "ready: {:?}",
        db.triviaqa_ready(2, &[], None, 10).await.unwrap()
    ));
    let stats = db.triviaqa_stats(2).await.unwrap();
    read.push(format!(
        "pool stats: {} {} {} {:?}",
        stats.total, stats.ready, stats.rejected, stats.by_group
    ));
    read.push(format!(
        "kv: {:?}",
        db.kv_get("triviaqa_ingested:https://example.org/qa.json")
            .await
            .unwrap()
    ));
    read
}

const READ: &[&str] = &[
    "finished rounds: 1",
    "questions: 3",
    "leaderboard: @alice:example.org Some(\"Alice\") 2/2 in 1",
    "leaderboard: @bob:example.org None 0/2 in 1",
    "alice: 2/2 in 1",
    "names: [(\"@alice:example.org\", \"Alice\")]",
    "unfinished: [4]",
    "evaluated in 3 and 4: 2 0",
    "running: 7 1 $running [\"Asia\", \"Africa\", \"Europe\", \"Oceania\"] 0 Asia",
    "so far in 4: {\"@bob:example.org\": (1, 1)}",
    "recently asked: true false",
    "groups: [\"Geography\", \"History\", \"Science\"]",
    "group counts: [(\"Geography\", 1), (\"History\", 1), (\"Science\", 1)]",
    "two days: [(\"@alice:example.org\", 2, 2), (\"@bob:example.org\", 0, 2)]",
    "boards posted: true false",
    "category: Geography asked 1 answers 0",
    "category: History asked 1 answers 1",
    "category: Science asked 1 answers 2",
    "alice's speed: None",
    "pool: 3",
    "unclassified: [3]",
    "ready: [TriviaQaRow { id: 1, question_text: \"Who wrote Hamlet?\", correct_answer: \"Shakespeare\", aliases: [\"Bard\"], category_group: Some(\"Entertainment\"), difficulty: Some(\"easy\"), distractors: Some([\"Marlowe\", \"Jonson\", \"Bacon\"]) }]",
    "pool stats: 3 1 1 [(\"Entertainment\", \"easy\", 1)]",
    "kv: Some(\"done\")",
];

/// The bot reads what the image before left in `created`'s database, and plays on in it.
async fn the_bot_takes_over(created: Created) {
    let dir = TempDir::new();
    let path = dir.path().join("quiz.db");
    left_by_the_image_before(&path, created);

    let db = db::open(&path).await.unwrap();
    assert_eq!(what_the_bot_reads(&db).await, READ, "{created:?}");

    // the running round is closed, the next one played
    db.finish_round_with_scores(
        4,
        1,
        &HashMap::from([("@bob:example.org".to_owned(), (1, 1))]),
    )
    .await
    .unwrap();
    let round = db
        .create_round(&RoundParams {
            room_id: "!quiz:example.org",
            n_questions_planned: 1,
            triggered_by: "schedule",
            config_answer_timeout: 30,
            config_questions_per_round: 1,
            config_timezone: "Europe/Berlin",
            config_category_id: None,
            config_difficulty: None,
        })
        .await
        .unwrap();
    assert_eq!(round, 5, "{created:?}");
    let question = db
        .insert_question(&QuestionParams {
            round_id: round,
            question_num: 1,
            matrix_event_id: Some("$next"),
            category: "Art",
            category_group: "Art",
            difficulty: "easy",
            question_text: "Who painted the Mona Lisa?",
            choices: &["Leonardo".to_owned(), "Monet".to_owned()],
            correct_index: 0,
            correct_answer_text: "Leonardo",
            answer_timeout_secs: 30,
        })
        .await
        .unwrap();
    assert_eq!(question, 8, "{created:?}");
    db.finish_round_with_scores(
        round,
        1,
        &HashMap::from([("@alice:example.org".to_owned(), (1, 1))]),
    )
    .await
    .unwrap();
    drop(db);

    // and after a restart, it reads all three rounds
    let db = db::open(&path).await.unwrap();
    assert_eq!(db.round_count().await.unwrap(), 3, "{created:?}");
    assert!(db
        .question_recently_asked("Who painted the Mona Lisa", 7)
        .await
        .unwrap());
    let alice = db.user_stats("@alice:example.org").await.unwrap().unwrap();
    assert_eq!(
        (
            alice.total_correct,
            alice.total_questions,
            alice.rounds_played
        ),
        (3, 3, 2),
        "{created:?}"
    );
}

#[tokio::test]
async fn a_database_the_image_before_created_is_read_and_played_on() {
    the_bot_takes_over(Created::ByTheImageBefore).await;
}

#[tokio::test]
async fn a_database_from_before_category_groups_is_read_and_played_on() {
    the_bot_takes_over(Created::BeforeCategoryGroups).await;
}

/// The tables, indexes and their SQL as SQLite keeps them, without the migrations' own table.
fn schema(path: &Path) -> Vec<(String, String, Option<String>)> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT type, name, sql FROM sqlite_master
             WHERE tbl_name != 'schema_migrations' ORDER BY type, name",
        )
        .unwrap();
    let rows = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    rows.collect::<rusqlite::Result<_>>().unwrap()
}

fn applied_migrations(path: &Path) -> Vec<i64> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare("SELECT version FROM schema_migrations ORDER BY version")
        .unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.collect::<rusqlite::Result<_>>().unwrap()
}

#[tokio::test]
async fn migration_1_keeps_a_database_of_the_image_before_and_makes_the_same_on_an_empty_one() {
    let dir = TempDir::new();
    for created in [Created::ByTheImageBefore, Created::BeforeCategoryGroups] {
        let path = dir.path().join(format!("{created:?}.db"));
        left_by_the_image_before(&path, created);
        let before = schema(&path);
        drop(db::open(&path).await.unwrap());
        assert_eq!(schema(&path), before, "{created:?}");
        assert_eq!(applied_migrations(&path), [1], "{created:?}");
    }
    let empty = dir.path().join("empty.db");
    drop(db::open(&empty).await.unwrap());
    assert_eq!(
        schema(&empty),
        schema(&dir.path().join("ByTheImageBefore.db"))
    );
    assert_eq!(applied_migrations(&empty), [1]);
}

/// How the image before opened its database (`Db::open` and `Db::migrate` before
/// `mxbot_common::sqlite`), step by step. Its `001`, `003`, `004` and `005` were only
/// `CREATE … IF NOT EXISTS`: they are written here as the tables and indexes they make, without
/// the columns the Rust steps after them add.
fn opened_by_the_image_before(path: &Path) {
    let mut conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA foreign_keys=ON;
         PRAGMA synchronous=NORMAL;",
    )
    .unwrap();
    let if_not_exists = |sql: &str| {
        sql.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ")
            .replace("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ")
    };
    let indexes: Vec<&str> = INDEXES.split_inclusive(';').collect();
    // 001
    conn.execute_batch(&if_not_exists(&format!(
        "{PLAYERS};\n{ROUNDS};\n{QUESTIONS_UP_TO_CATEGORY}{CATEGORY_GROUP}{QUESTIONS_FROM_DIFFICULTY});\n\
         {ANSWERS};\n{ROUND_SCORES};\n{BOT_KV};\n{}",
        indexes[..8].concat()
    )))
    .unwrap();
    // 002
    conn.execute_batch(
        "UPDATE round_scores
         SET total_count = (
             SELECT COALESCE(r.n_questions_actual, r.n_questions_planned)
             FROM rounds r
             WHERE r.id = round_scores.round_id
         )
         WHERE total_count < (
             SELECT COALESCE(r.n_questions_actual, r.n_questions_planned)
             FROM rounds r
             WHERE r.id = round_scores.round_id
         );",
    )
    .unwrap();
    // 003
    conn.execute_batch(&if_not_exists(&format!(
        "{MONTHLY_LEADERBOARD_POSTS};\n{}",
        indexes[8]
    )))
    .unwrap();
    // questions.category_group and questions.normalized_text, added and filled in Rust
    for (column, fill) in [
        (
            "category_group",
            crate::fetcher::category_group_label as fn(&str) -> String,
        ),
        ("normalized_text", db::normalize_question_text),
    ] {
        let source = if column == "category_group" {
            "category"
        } else {
            "question_text"
        };
        let has_column = conn
            .prepare("PRAGMA table_info(questions)")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .any(|name| name.unwrap() == column);
        if !has_column {
            conn.execute(
                &format!("ALTER TABLE questions ADD COLUMN {column} TEXT"),
                [],
            )
            .unwrap();
        }
        let rows: Vec<(i64, String)> = conn
            .prepare(&format!(
                "SELECT id, {source} FROM questions WHERE {column} IS NULL OR {column} = ''"
            ))
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let tx = conn.transaction().unwrap();
        for (id, text) in rows {
            tx.execute(
                &format!("UPDATE questions SET {column} = ?1 WHERE id = ?2"),
                rusqlite::params![fill(&text), id],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    // 004, 005
    conn.execute_batch(&if_not_exists(&format!(
        "{}\n{};\n{}",
        indexes[9],
        TRIVIAQA_POOL.replace(
            "\n, generation_version INTEGER, rejected_reason TEXT)",
            "\n)"
        ),
        indexes[10]
    )))
    .unwrap();
    // triviaqa_pool's generation columns, added in Rust
    let names: Vec<String> = conn
        .prepare("PRAGMA table_info(triviaqa_pool)")
        .unwrap()
        .query_map([], |r| r.get(1))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for (column, kind) in [
        ("generation_version", "INTEGER"),
        ("rejected_reason", "TEXT"),
    ] {
        if !names.iter().any(|n| n == column) {
            conn.execute(
                &format!("ALTER TABLE triviaqa_pool ADD COLUMN {column} {kind}"),
                [],
            )
            .unwrap();
        }
    }
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_triviaqa_pool_ready
                 ON triviaqa_pool (generation_version, category_group, difficulty)",
        [],
    )
    .unwrap();
}

#[tokio::test]
async fn the_image_before_opens_a_database_this_one_opened_and_changes_nothing() {
    let dir = TempDir::new();
    for created in [
        None,
        Some(Created::ByTheImageBefore),
        Some(Created::BeforeCategoryGroups),
    ] {
        let path = dir.path().join(format!("{created:?}.db"));
        if let Some(created) = created {
            left_by_the_image_before(&path, created);
        }
        let db = db::open(&path).await.unwrap();
        let round = db
            .create_round(&RoundParams {
                room_id: "!quiz:example.org",
                n_questions_planned: 1,
                triggered_by: "schedule",
                config_answer_timeout: 30,
                config_questions_per_round: 1,
                config_timezone: "Europe/Berlin",
                config_category_id: None,
                config_difficulty: None,
            })
            .await
            .unwrap();
        db.finish_round_with_scores(
            round,
            1,
            &HashMap::from([("@alice:example.org".to_owned(), (1, 1))]),
        )
        .await
        .unwrap();
        drop(db);
        let after = schema(&path);

        // rolled back: the image before opens it, and the update again after that
        opened_by_the_image_before(&path);
        assert_eq!(schema(&path), after, "{created:?}");
        let db = db::open(&path).await.unwrap();
        let rounds = if created.is_some() { 2 } else { 1 };
        assert_eq!(db.round_count().await.unwrap(), rounds, "{created:?}");
    }
}

#[tokio::test]
async fn a_database_no_image_brought_up_to_date_is_refused_as_it_was_until_the_image_before_did() {
    let dir = TempDir::new();
    let path = dir.path().join("may.db");
    // as the first image with a database created it (May 2026)
    let indexes: Vec<&str> = INDEXES.split_inclusive(';').collect();
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!(
            "{PLAYERS};\n{ROUNDS};\n{QUESTIONS_UP_TO_CATEGORY}{QUESTIONS_FROM_DIFFICULTY});\n\
             {ANSWERS};\n{ROUND_SCORES};\n{BOT_KV};\n{}",
            indexes[..8].concat()
        ))
        .unwrap();
    let before = schema(&path);
    let error = format!("{:#}", db::open(&path).await.err().unwrap());
    assert!(error.starts_with("Applying migration 1"), "{error}");
    assert_eq!(schema(&path), before);
    // refused before any migration: not even the migrations' own table stays behind
    assert!(!migrations_table(&path));

    // the image before brings it up to date (as it left databases from May), then this one
    // opens it
    opened_by_the_image_before(&path);
    let brought_up = dir.path().join("brought-up.db");
    left_by_the_image_before(&brought_up, Created::BeforeCategoryGroups);
    assert_eq!(schema(&path), schema(&brought_up));
    let db = db::open(&path).await.unwrap();
    assert_eq!(db.round_count().await.unwrap(), 0);
}

/// Whether the database has the migrations' own table.
fn migrations_table(path: &Path) -> bool {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = 'schema_migrations')",
            [],
            |r| r.get(0),
        )
        .unwrap()
}
