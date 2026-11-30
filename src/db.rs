//! SQLite persistence layer via rusqlite + spawn_blocking.
//!
//! The database file lives at `{STORE_PATH}/quiz.db`: same directory as
//! state.json.  No separate process or configuration required.

use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use rand::Rng;
use rusqlite::{params, Connection, OptionalExtension};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
};
use tracing::info;

use crate::fetcher;

// ── Pool wrapper ──────────────────────────────────────────────────────────────

pub struct Db {
    conn: Arc<Mutex<Connection>>,
}

// ── Result types ──────────────────────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq)]
pub struct LeaderboardEntry {
    pub user_id: String,
    pub display_name: Option<String>,
    pub total_correct: i64,
    pub total_questions: i64,
    pub rounds_played: i64,
    /// Wilson score lower bound (95 % CI). The sort key used by the leaderboard.
    /// Ranges 0..1; penalises small sample sizes so occasional lucky players
    /// don't outrank consistent regulars.
    pub wilson_score: f64,
}

pub type MonthlyLeaderboardEntry = LeaderboardEntry;

// ── Wilson score ──────────────────────────────────────────────────────────────

/// Lower bound of the Wilson score confidence interval for a binomial proportion.
///
/// Uses z = 1.96 (95 % confidence).  Returns 0 when `total == 0`.
///
/// Properties that make it fair for a game leaderboard:
/// * 5/5  correct (100 %) → ~0.57   (small sample, low confidence)
/// * 47/50 correct (94 %) → ~0.83   (large sample, high confidence)
/// * 0/0  answered        →  0.00   (no data)
pub fn wilson_lower_bound(correct: i64, total: i64) -> f64 {
    if total == 0 {
        return 0.0;
    }
    let n = total as f64;
    let p = correct as f64 / n;
    let z = 1.96_f64;
    let z2 = z * z;
    let centre_adj = z2 / (2.0 * n);
    let margin = z * ((p * (1.0 - p) / n + z2 / (4.0 * n * n)).sqrt());
    let denominator = 1.0 + z2 / n;
    (p + centre_adj - margin) / denominator
}

pub struct UserStatsRow {
    pub total_correct: i64,
    pub total_questions: i64,
    pub rounds_played: i64,
}

pub struct CategoryStat {
    pub category: String,
    pub questions_asked: i64,
    pub total_answers: i64,
    pub correct_answers: i64,
}

pub struct SpeedEntry {
    pub user_id: String,
    pub avg_secs: f64,
    pub sample_count: i64,
}

/// Users who have 1–2 correct answers (below the 3-sample speed threshold).
pub struct SpeedNearEntry {
    pub user_id: String,
    pub correct_count: i64,
}

pub struct UserCategoryStat {
    pub category: String,
    pub answered: i64,
    pub correct: i64,
}

/// A single user's final answer including timing metadata.
#[derive(Clone, Debug)]
pub struct AnswerRecord {
    pub choice: u8,
    pub source: &'static str, // 'reaction' | 'text' | 'reconciled'
    pub submitted_at: DateTime<Utc>,
    pub changed_answer: bool,
}

// ── Spawn-blocking helper ─────────────────────────────────────────────────────

impl Db {
    /// Run a synchronous closure on the connection inside spawn_blocking.
    async fn run<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().map_err(|e| anyhow::anyhow!("DB mutex: {e}"))?;
            f(&mut conn)
        })
        .await
        .map_err(|e| anyhow::anyhow!("spawn_blocking: {e}"))?
    }
}

// ── Open & migrate ────────────────────────────────────────────────────────────

/// The bot's database at `path` (`:memory:` for one in memory), opened and brought to the
/// current schema.
pub async fn open(path: &Path) -> Result<Db> {
    let db = Db::open(path).await?;
    db.migrate().await?;
    Ok(db)
}

impl Db {
    pub async fn open(path: &Path) -> Result<Self> {
        let path = path.to_owned();
        let conn = tokio::task::spawn_blocking(move || -> Result<Connection> {
            let conn = Connection::open(&path)
                .with_context(|| format!("Opening SQLite at {}", path.display()))?;
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA foreign_keys=ON;
                 PRAGMA synchronous=NORMAL;",
            )?;
            Ok(conn)
        })
        .await
        .map_err(|e| anyhow::anyhow!("spawn_blocking: {e}"))??;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub async fn migrate(&self) -> Result<()> {
        self.run(|conn| {
            conn.execute_batch(include_str!("../migrations/001_initial.sql"))
                .context("Applying DB schema")?;
            conn.execute_batch(include_str!("../migrations/002_fix_round_totals.sql"))
                .context("Backfilling round_scores.total_count")?;
            conn.execute_batch(include_str!("../migrations/003_monthly_leaderboard.sql"))
                .context("Applying monthly leaderboard schema")?;
            Self::migrate_category_group_column(conn)
                .context("Migrating questions.category_group")?;
            Self::migrate_normalized_text_column(conn)
                .context("Migrating questions.normalized_text")?;
            conn.execute_batch(include_str!("../migrations/004_question_reuse_policy.sql"))
                .context("Applying question reuse policy schema")?;
            conn.execute_batch(include_str!("../migrations/005_triviaqa.sql"))
                .context("Applying TriviaQA pool schema")?;
            Self::migrate_triviaqa_generation_columns(conn)
                .context("Migrating TriviaQA generation columns")?;
            Ok(())
        })
        .await?;
        info!("DB schema applied");
        Ok(())
    }

    /// `generation_version` (which prompt produced a row's classification,
    /// rows from an older one are re-classified) and `rejected_reason` (the
    /// LLM or an admin found the question unsuitable; never served).
    fn migrate_triviaqa_generation_columns(conn: &mut Connection) -> Result<()> {
        let names = {
            let mut stmt = conn.prepare("PRAGMA table_info(triviaqa_pool)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        if !names.iter().any(|n| n == "generation_version") {
            conn.execute(
                "ALTER TABLE triviaqa_pool ADD COLUMN generation_version INTEGER",
                [],
            )?;
        }
        if !names.iter().any(|n| n == "rejected_reason") {
            conn.execute(
                "ALTER TABLE triviaqa_pool ADD COLUMN rejected_reason TEXT",
                [],
            )?;
        }
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_triviaqa_pool_ready
                 ON triviaqa_pool (generation_version, category_group, difficulty)",
            [],
        )?;
        Ok(())
    }

    fn migrate_category_group_column(conn: &mut Connection) -> Result<()> {
        let has_column = {
            let mut stmt = conn.prepare("PRAGMA table_info(questions)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            let names = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            names.iter().any(|name| name == "category_group")
        };

        if !has_column {
            conn.execute("ALTER TABLE questions ADD COLUMN category_group TEXT", [])?;
        }

        let rows = {
            let mut stmt = conn.prepare(
                "SELECT id, category
                 FROM questions
                 WHERE category_group IS NULL OR category_group = ''",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };

        let tx = conn.transaction()?;
        for (id, category) in rows {
            let group = fetcher::category_group_label(&category);
            tx.execute(
                "UPDATE questions SET category_group = ?1 WHERE id = ?2",
                params![group, id],
            )?;
        }
        tx.commit()?;

        Ok(())
    }

    /// Add and backfill `questions.normalized_text`, used to catch
    /// near-duplicate questions that differ only in punctuation/whitespace
    /// (e.g. OpenTDB entries for the same fact that quote the answer
    /// differently: `Who painted "The Starry Night"?` vs `Who painted the
    /// Starry Night?`). Plain SQL can't strip punctuation portably, so the
    /// column is populated here rather than in a .sql migration.
    fn migrate_normalized_text_column(conn: &mut Connection) -> Result<()> {
        let has_column = {
            let mut stmt = conn.prepare("PRAGMA table_info(questions)")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
            let names = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            names.iter().any(|name| name == "normalized_text")
        };

        if !has_column {
            conn.execute("ALTER TABLE questions ADD COLUMN normalized_text TEXT", [])?;
        }

        let rows = {
            let mut stmt = conn.prepare(
                "SELECT id, question_text
                 FROM questions
                 WHERE normalized_text IS NULL OR normalized_text = ''",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };

        let tx = conn.transaction()?;
        for (id, question_text) in rows {
            let normalized = normalize_question_text(&question_text);
            tx.execute(
                "UPDATE questions SET normalized_text = ?1 WHERE id = ?2",
                params![normalized, id],
            )?;
        }
        tx.commit()?;

        Ok(())
    }
}

/// Fold a question down to a form suitable for near-duplicate comparison:
/// lower-case, punctuation stripped entirely (not just quotes), whitespace
/// collapsed. Two OpenTDB entries that differ only in how they quote a
/// title or phrase (`"The Starry Night"` vs `the Starry Night`) normalize
/// to the same string.
pub fn normalize_question_text(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

// ── Key-value helpers ─────────────────────────────────────────────────────────

impl Db {
    pub async fn kv_get(&self, key: &str) -> Result<Option<String>> {
        let key = key.to_owned();
        self.run(move |conn| {
            let mut stmt = conn.prepare_cached("SELECT value FROM bot_kv WHERE key = ?1")?;
            let mut rows = stmt.query(params![key])?;
            Ok(rows.next()?.map(|r| r.get::<_, String>(0)).transpose()?)
        })
        .await
    }

    pub async fn kv_set(&self, key: &str, value: &str) -> Result<()> {
        let (key, value) = (key.to_owned(), value.to_owned());
        self.run(move |conn| {
            conn.execute(
                "INSERT INTO bot_kv (key, value, updated_at)
                 VALUES (?1, ?2, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                 ON CONFLICT (key) DO UPDATE
                   SET value = excluded.value,
                       updated_at = excluded.updated_at",
                params![key, value],
            )?;
            Ok(())
        })
        .await
    }
}

// ── Player registry ───────────────────────────────────────────────────────────

impl Db {
    pub async fn upsert_player(&self, user_id: &str, display_name: Option<&str>) -> Result<()> {
        let user_id = user_id.to_owned();
        let display_name = display_name.map(str::to_owned);
        self.run(move |conn| {
            match &display_name {
                Some(name) => conn.execute(
                    "INSERT INTO players (user_id, display_name)
                     VALUES (?1, ?2)
                     ON CONFLICT (user_id) DO UPDATE
                       SET display_name = excluded.display_name,
                           last_seen_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
                    params![user_id, name],
                )?,
                None => conn.execute(
                    "INSERT INTO players (user_id)
                     VALUES (?1)
                     ON CONFLICT (user_id) DO UPDATE
                       SET last_seen_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
                    params![user_id],
                )?,
            };
            Ok(())
        })
        .await
    }

    pub async fn update_display_names(&self, names: &HashMap<String, String>) -> Result<()> {
        for (user_id, display_name) in names {
            self.upsert_player(user_id, Some(display_name)).await?;
        }
        Ok(())
    }

    /// All known display names, keyed by user ID. Used to render mention
    /// pills with a friendly label in contexts (e.g. command replies) that
    /// have no live room query to draw fresher names from. See
    /// `format::mentionify_with_names`.
    pub async fn player_display_names(&self) -> Result<HashMap<String, String>> {
        self.run(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT user_id, display_name FROM players WHERE display_name IS NOT NULL",
            )?;
            let rows =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
            rows.collect::<rusqlite::Result<HashMap<_, _>>>()
                .map_err(|e| anyhow::anyhow!(e))
        })
        .await
    }
}

// ── Rounds ────────────────────────────────────────────────────────────────────

pub struct RoundParams<'a> {
    pub room_id: &'a str,
    pub n_questions_planned: i32,
    pub triggered_by: &'a str,
    pub config_answer_timeout: i32,
    pub config_questions_per_round: i32,
    pub config_timezone: &'a str,
    pub config_category_id: Option<i32>,
    pub config_difficulty: Option<&'a str>,
}

impl Db {
    pub async fn create_round(&self, p: &RoundParams<'_>) -> Result<i64> {
        let room_id = p.room_id.to_owned();
        let n_planned = p.n_questions_planned;
        let triggered_by = p.triggered_by.to_owned();
        let timeout = p.config_answer_timeout;
        let n_per_round = p.config_questions_per_round;
        let timezone = p.config_timezone.to_owned();
        let category_id = p.config_category_id;
        let difficulty = p.config_difficulty.map(str::to_owned);

        self.run(move |conn| {
            conn.execute(
                "INSERT INTO rounds
                   (room_id, n_questions_planned, triggered_by,
                    config_answer_timeout, config_questions_per_round,
                    config_timezone, config_category_id, config_difficulty)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    room_id,
                    n_planned,
                    triggered_by,
                    timeout,
                    n_per_round,
                    timezone,
                    category_id,
                    difficulty
                ],
            )?;
            Ok(conn.last_insert_rowid())
        })
        .await
    }

    pub async fn finish_round_with_scores(
        &self,
        round_id: i64,
        n_actual: i32,
        scores: &HashMap<String, (u32, u32)>,
    ) -> Result<()> {
        let scores = scores.clone();
        self.run(move |conn| {
            let tx = conn.transaction()?;
            tx.execute(
                "UPDATE rounds
                 SET ended_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
                     n_questions_actual = ?1
                 WHERE id = ?2",
                params![n_actual, round_id],
            )?;
            for (user_id, &(correct, total)) in &scores {
                tx.execute(
                    "INSERT INTO round_scores
                        (round_id, user_id, correct_count, total_count)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (round_id, user_id) DO UPDATE
                       SET correct_count = excluded.correct_count,
                           total_count = excluded.total_count",
                    params![round_id, user_id, correct as i64, total as i64],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

// ── Rounds a restart interrupted ─────────────────────────────────────────────

/// A round begun and not finished (`ended_at` unset): the bot stopped during it.
#[derive(Clone, Debug, PartialEq)]
pub struct UnfinishedRound {
    pub id: i64,
    pub started_at: DateTime<Utc>,
}

/// The question of an unfinished round that was running: posted, not evaluated yet.
#[derive(Clone, Debug, PartialEq)]
pub struct RunningQuestion {
    pub id: i64,
    pub question_num: i32,
    pub matrix_event_id: String,
    pub question_text: String,
    pub choices: Vec<String>,
    pub correct_index: u8,
    pub correct_answer_text: String,
    pub asked_at: DateTime<Utc>,
}

fn parse_utc(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

impl Db {
    /// The rounds in `room_id` begun and not finished, oldest first.
    pub async fn unfinished_rounds(&self, room_id: &str) -> Result<Vec<UnfinishedRound>> {
        let room_id = room_id.to_owned();
        self.run(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, started_at FROM rounds
                 WHERE room_id = ?1 AND ended_at IS NULL ORDER BY id",
            )?;
            let rows = stmt.query_map(params![room_id], |r| {
                Ok(UnfinishedRound {
                    id: r.get(0)?,
                    started_at: parse_utc(&r.get::<_, String>(1)?),
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// How many questions of `round_id` were evaluated (their counts are recorded).
    pub async fn evaluated_questions(&self, round_id: i64) -> Result<u32> {
        self.run(move |conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM questions
                 WHERE round_id = ?1 AND n_answers_received IS NOT NULL",
                params![round_id],
                |r| r.get::<_, u32>(0),
            )?)
        })
        .await
    }

    /// The question of `round_id` that was posted and not evaluated, if any (the last one).
    pub async fn running_question(&self, round_id: i64) -> Result<Option<RunningQuestion>> {
        self.run(move |conn| {
            let row = conn
                .query_row(
                    "SELECT id, question_num, matrix_event_id, question_text, choices,
                            correct_index, correct_answer_text, asked_at
                     FROM questions
                     WHERE round_id = ?1 AND n_answers_received IS NULL
                       AND matrix_event_id IS NOT NULL
                     ORDER BY question_num DESC LIMIT 1",
                    params![round_id],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, i32>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, i64>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, String>(7)?,
                        ))
                    },
                )
                .optional()?;
            let Some((id, num, event, text, choices, correct, answer, asked)) = row else {
                return Ok(None);
            };
            Ok(Some(RunningQuestion {
                id,
                question_num: num,
                matrix_event_id: event,
                question_text: text,
                choices: serde_json::from_str(&choices).context("a question's choices")?,
                correct_index: u8::try_from(correct).unwrap_or(0),
                correct_answer_text: answer,
                asked_at: parse_utc(&asked),
            }))
        })
        .await
    }

    /// Each player's (correct, answered) in `round_id` so far, from the recorded answers.
    pub async fn round_scores_so_far(&self, round_id: i64) -> Result<HashMap<String, (u32, u32)>> {
        self.run(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT user_id, SUM(is_correct), COUNT(*) FROM answers
                 WHERE round_id = ?1 GROUP BY user_id",
            )?;
            let rows = stmt.query_map(params![round_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    (r.get::<_, u32>(1)?, r.get::<_, u32>(2)?),
                ))
            })?;
            Ok(rows.collect::<rusqlite::Result<HashMap<_, _>>>()?)
        })
        .await
    }

    /// Move a round and its questions `by` into the past (tests).
    #[cfg(test)]
    pub async fn backdate_round(&self, round_id: i64, by: chrono::Duration) -> Result<()> {
        let at = (Utc::now() - by).to_rfc3339_opts(SecondsFormat::Millis, true);
        self.run(move |conn| {
            conn.execute(
                "UPDATE rounds SET started_at = ?1 WHERE id = ?2",
                params![at, round_id],
            )?;
            conn.execute(
                "UPDATE questions SET asked_at = ?1 WHERE round_id = ?2",
                params![at, round_id],
            )?;
            Ok(())
        })
        .await
    }
}

// ── Questions ─────────────────────────────────────────────────────────────────

pub struct QuestionParams<'a> {
    pub round_id: i64,
    pub question_num: i32,
    pub matrix_event_id: Option<&'a str>,
    pub category: &'a str,
    pub category_group: &'a str,
    pub difficulty: &'a str,
    pub question_text: &'a str,
    pub choices: &'a [String],
    pub correct_index: i16,
    pub correct_answer_text: &'a str,
    pub answer_timeout_secs: i32,
}

impl Db {
    pub async fn insert_question(&self, p: &QuestionParams<'_>) -> Result<i64> {
        let round_id = p.round_id;
        let question_num = p.question_num;
        let matrix_event_id = p.matrix_event_id.map(str::to_owned);
        let category = p.category.to_owned();
        let category_group = p.category_group.to_owned();
        let difficulty = p.difficulty.to_owned();
        let question_text = p.question_text.to_owned();
        let choices_json = serde_json::to_string(p.choices)?;
        let correct_index = p.correct_index as i32;
        let correct_answer = p.correct_answer_text.to_owned();
        let timeout = p.answer_timeout_secs;
        let normalized_text = normalize_question_text(&question_text);

        self.run(move |conn| {
            conn.execute(
                "INSERT INTO questions
                   (round_id, question_num, matrix_event_id,
                    category, category_group, difficulty, question_text,
                    normalized_text, choices, correct_index, correct_answer_text,
                    answer_timeout_secs)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    round_id,
                    question_num,
                    matrix_event_id,
                    category,
                    category_group,
                    difficulty,
                    question_text,
                    normalized_text,
                    choices_json,
                    correct_index,
                    correct_answer,
                    timeout
                ],
            )?;
            Ok(conn.last_insert_rowid())
        })
        .await
    }

    pub async fn update_question_stats(
        &self,
        question_id: i64,
        n_answers: i32,
        n_correct: i32,
        n_wrong: i32,
    ) -> Result<()> {
        self.run(move |conn| {
            conn.execute(
                "UPDATE questions
                 SET n_answers_received = ?1, n_correct = ?2, n_wrong = ?3
                 WHERE id = ?4",
                params![n_answers, n_correct, n_wrong, question_id],
            )?;
            Ok(())
        })
        .await
    }
}

// ── TriviaQA pool ─────────────────────────────────────────────────────────────
//
// A static local corpus (ingested once, see `crate::triviaqa`), distinct
// from `questions` (the "what has actually been asked" history that both
// OpenTDB and TriviaQA share for cross-source deduplication).

/// One TriviaQA question/answer pair, plus any previously-generated and
/// cached classification (`category_group`/`difficulty`, reusing the bot's
/// existing OpenTDB-derived vocabulary, see `fetcher::CATEGORY_GROUPS`) and
/// distractors. All three are `None`/empty until first classified, which
/// happens together in one LLM call. See `crate::triviaqa`.
#[derive(Clone, Debug, PartialEq)]
pub struct TriviaQaRow {
    pub id: i64,
    pub question_text: String,
    pub correct_answer: String,
    pub aliases: Vec<String>,
    pub category_group: Option<String>,
    pub difficulty: Option<String>,
    pub distractors: Option<Vec<String>>,
}

/// One row to ingest from the downloaded dataset.
#[derive(Debug)]
pub struct TriviaQaImportRow {
    pub question_text: String,
    pub correct_answer: String,
    pub aliases: Vec<String>,
}

impl Db {
    pub async fn triviaqa_pool_count(&self) -> Result<i64> {
        self.run(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM triviaqa_pool", [], |r| r.get(0))?))
            .await
    }

    /// Batch-insert freshly downloaded entries, skipping any whose
    /// `question_text` already exists (safe to call again on a re-ingest,
    /// e.g. after `max_pool_size` was raised). Returns how many were
    /// actually new.
    pub async fn insert_triviaqa_entries(&self, entries: Vec<TriviaQaImportRow>) -> Result<usize> {
        self.run(move |conn| {
            let tx = conn.transaction()?;
            let mut inserted = 0usize;
            {
                let mut stmt = tx.prepare_cached(
                    "INSERT OR IGNORE INTO triviaqa_pool
                        (question_text, normalized_text, correct_answer, aliases)
                     VALUES (?1, ?2, ?3, ?4)",
                )?;
                for entry in &entries {
                    let normalized = normalize_question_text(&entry.question_text);
                    let aliases_json = serde_json::to_string(&entry.aliases)?;
                    inserted += stmt.execute(params![
                        entry.question_text,
                        normalized,
                        entry.correct_answer,
                        aliases_json
                    ])?;
                }
            }
            tx.commit()?;
            Ok(inserted)
        })
        .await
    }

    /// Up to `limit` rows still needing (re-)classification under
    /// `version`: never classified, or by an older prompt, and not rejected.
    /// Starts at a random id so batches spread across the pool.
    pub async fn triviaqa_unclassified(
        &self,
        version: i64,
        limit: usize,
    ) -> Result<Vec<TriviaQaRow>> {
        self.run(move |conn| {
            let bounds: Option<(i64, i64)> = conn
                .query_row("SELECT MIN(id), MAX(id) FROM triviaqa_pool", [], |r| {
                    Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?))
                })
                .optional()?
                .and_then(|(a, b)| a.zip(b));
            let Some((min_id, max_id)) = bounds else {
                return Ok(Vec::new());
            };
            let target = rand::thread_rng().gen_range(min_id..=max_id.max(min_id));
            let pending = "rejected_reason IS NULL \
                 AND (generation_version IS NULL OR generation_version < ?2)";
            let mut rows: Vec<TriviaQaRow> = Vec::new();
            for sql in [
                format!("{TRIVIAQA_SELECT} WHERE id >= ?1 AND {pending} ORDER BY id LIMIT ?3"),
                format!("{TRIVIAQA_SELECT} WHERE id < ?1 AND {pending} ORDER BY id DESC LIMIT ?3"),
            ] {
                let missing = limit - rows.len();
                if missing == 0 {
                    break;
                }
                let mut stmt = conn.prepare_cached(&sql)?;
                let found = stmt
                    .query_map(params![target, version, missing as i64], triviaqa_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows.extend(found);
            }
            Ok(rows)
        })
        .await
    }

    /// Up to `limit` random rows ready to serve: classified by `version`,
    /// not rejected, in one of `groups` (any if empty) and (if given) of
    /// `difficulty`.
    pub async fn triviaqa_ready(
        &self,
        version: i64,
        groups: &[&str],
        difficulty: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TriviaQaRow>> {
        let groups: Vec<String> = groups.iter().map(|g| g.to_string()).collect();
        let difficulty = difficulty.map(str::to_owned);
        self.run(move |conn| {
            let mut sql = format!(
                "{TRIVIAQA_SELECT} WHERE generation_version = ? AND rejected_reason IS NULL \
                 AND distractors IS NOT NULL"
            );
            let mut values = vec![rusqlite::types::Value::Integer(version)];
            if !groups.is_empty() {
                sql.push_str(&format!(
                    " AND category_group IN ({})",
                    vec!["?"; groups.len()].join(",")
                ));
                values.extend(groups.iter().cloned().map(rusqlite::types::Value::Text));
            }
            if let Some(d) = &difficulty {
                sql.push_str(" AND difficulty = ?");
                values.push(rusqlite::types::Value::Text(d.clone()));
            }
            sql.push_str(" ORDER BY RANDOM() LIMIT ?");
            values.push(rusqlite::types::Value::Integer(limit as i64));
            let mut stmt = conn.prepare_cached(&sql)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(values), triviaqa_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub async fn triviaqa_row(&self, id: i64) -> Result<Option<TriviaQaRow>> {
        self.run(move |conn| {
            Ok(conn
                .query_row(
                    &format!("{TRIVIAQA_SELECT} WHERE id = ?1"),
                    params![id],
                    triviaqa_row,
                )
                .optional()?)
        })
        .await
    }

    /// Cache a validated classification + distractors on a pool row, so
    /// re-serving this question later (once its reuse cooldown expires)
    /// doesn't pay for another LLM call.
    pub async fn save_triviaqa_generation(
        &self,
        id: i64,
        version: i64,
        category_group: &str,
        difficulty: &str,
        distractors: &[String],
    ) -> Result<()> {
        let json = serde_json::to_string(distractors)?;
        let category_group = category_group.to_owned();
        let difficulty = difficulty.to_owned();
        self.run(move |conn| {
            conn.execute(
                "UPDATE triviaqa_pool
                 SET category_group = ?1,
                     difficulty = ?2,
                     distractors = ?3,
                     distractors_generated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
                     generation_version = ?4
                 WHERE id = ?5",
                params![category_group, difficulty, json, version, id],
            )?;
            Ok(())
        })
        .await
    }

    /// Never serve this question (unsuitable per the LLM, or by an admin).
    pub async fn reject_triviaqa(&self, id: i64, version: i64, reason: &str) -> Result<bool> {
        let reason = reason.to_owned();
        self.run(move |conn| {
            let n = conn.execute(
                "UPDATE triviaqa_pool
                 SET rejected_reason = ?1, generation_version = ?2
                 WHERE id = ?3",
                params![reason, version, id],
            )?;
            Ok(n > 0)
        })
        .await
    }

    /// Pool size, how much is classified/ready/rejected, and ready questions
    /// per (group, difficulty).
    pub async fn triviaqa_stats(&self, version: i64) -> Result<TriviaQaStats> {
        self.run(move |conn| {
            let (total, ready, rejected): (i64, i64, i64) = conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(SUM(generation_version = ?1 AND rejected_reason IS NULL
                                     AND distractors IS NOT NULL), 0),
                        COALESCE(SUM(rejected_reason IS NOT NULL), 0)
                 FROM triviaqa_pool",
                params![version],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            let mut stmt = conn.prepare(
                "SELECT category_group, difficulty, COUNT(*) FROM triviaqa_pool
                 WHERE generation_version = ?1 AND rejected_reason IS NULL
                   AND distractors IS NOT NULL
                 GROUP BY 1, 2 ORDER BY 1, 2",
            )?;
            let by_group = stmt
                .query_map(params![version], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(TriviaQaStats {
                total,
                ready,
                rejected,
                by_group,
            })
        })
        .await
    }
}

const TRIVIAQA_SELECT: &str = "SELECT id, question_text, correct_answer, aliases, distractors, \
     category_group, difficulty FROM triviaqa_pool";

fn triviaqa_row(r: &rusqlite::Row) -> rusqlite::Result<TriviaQaRow> {
    let aliases_json: String = r.get(3)?;
    let distractors_json: Option<String> = r.get(4)?;
    Ok(TriviaQaRow {
        id: r.get(0)?,
        question_text: r.get(1)?,
        correct_answer: r.get(2)?,
        aliases: serde_json::from_str(&aliases_json).unwrap_or_default(),
        category_group: r.get(5)?,
        difficulty: r.get(6)?,
        distractors: distractors_json.and_then(|s| serde_json::from_str(&s).ok()),
    })
}

/// See `Db::triviaqa_stats`.
#[derive(Debug, Default)]
pub struct TriviaQaStats {
    pub total: i64,
    pub ready: i64,
    pub rejected: i64,
    /// (category group, difficulty, ready count)
    pub by_group: Vec<(String, String, i64)>,
}

// ── Answers ───────────────────────────────────────────────────────────────────

impl Db {
    pub async fn insert_answers(
        &self,
        question_id: i64,
        round_id: i64,
        answers: &HashMap<String, AnswerRecord>,
        correct_index: u8,
    ) -> Result<()> {
        // Upsert players first (best-effort).
        for user_id in answers.keys() {
            self.upsert_player(user_id, None).await.ok();
        }

        let answers = answers.clone();
        self.run(move |conn| {
            let tx = conn.transaction()?;
            for (user_id, rec) in &answers {
                let is_correct = (rec.choice == correct_index) as i32;
                let choice_i = rec.choice as i32;
                let changed_answer = rec.changed_answer as i32;
                let submitted_at = rec.submitted_at.to_rfc3339();
                tx.execute(
                    "INSERT INTO answers
                       (question_id, round_id, user_id,
                        choice_index, is_correct, source,
                        submitted_at, changed_answer)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT (question_id, user_id) DO UPDATE
                       SET choice_index   = excluded.choice_index,
                           is_correct     = excluded.is_correct,
                           source         = excluded.source,
                           submitted_at   = excluded.submitted_at,
                           changed_answer = excluded.changed_answer",
                    params![
                        question_id,
                        round_id,
                        user_id,
                        choice_i,
                        is_correct,
                        rec.source,
                        submitted_at,
                        changed_answer
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

// ── Stats queries ─────────────────────────────────────────────────────────────

impl Db {
    pub async fn leaderboard(&self) -> Result<Vec<LeaderboardEntry>> {
        let entries = self
            .run(|conn| {
                let mut stmt = conn.prepare_cached(
                    "SELECT
                     rs.user_id,
                     p.display_name,
                     SUM(rs.correct_count) AS total_correct,
                     SUM(rs.total_count)   AS total_questions,
                     COUNT(*)              AS rounds_played
                 FROM round_scores rs
                 LEFT JOIN players p ON p.user_id = rs.user_id
                 GROUP BY rs.user_id, p.display_name",
                )?;
                let rows = stmt.query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| anyhow::anyhow!(e))
            })
            .await?;

        Ok(rank_entries(entries))
    }

    pub async fn user_stats(&self, user_id: &str) -> Result<Option<UserStatsRow>> {
        let user_id = user_id.to_owned();
        self.run(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT
                     COALESCE(SUM(correct_count), 0) AS total_correct,
                     COALESCE(SUM(total_count), 0)   AS total_questions,
                     COUNT(*)                        AS rounds_played
                 FROM round_scores
                 WHERE user_id = ?1",
            )?;
            let row = stmt.query_row(params![user_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?;
            if row.1 == 0 {
                return Ok(None);
            }
            Ok(Some(UserStatsRow {
                total_correct: row.0,
                total_questions: row.1,
                rounds_played: row.2,
            }))
        })
        .await
    }

    pub async fn round_count(&self) -> Result<i64> {
        self.run(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM rounds WHERE ended_at IS NOT NULL",
                [],
                |r| r.get(0),
            )?)
        })
        .await
    }

    pub async fn question_count(&self) -> Result<i64> {
        self.run(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM questions", [], |r| r.get(0))?))
            .await
    }

    /// True if a question matching `question_text` (exact text, or
    /// [`normalize_question_text`]-equal, which catches near-duplicates that only
    /// differ in punctuation/whitespace, e.g. quoted vs. unquoted titles)
    /// was asked within the last `cooldown_days` days.
    ///
    /// Matches older than the cooldown don't count: without an expiry,
    /// dedup against unbounded history means small OpenTDB category pools
    /// (some have well under 100 questions) permanently exhaust and every
    /// draw becomes a forced repeat. Aging matches out lets the pool
    /// recycle instead. See `fetcher::QUESTION_REUSE_COOLDOWN_DAYS`.
    pub async fn question_recently_asked(
        &self,
        question_text: &str,
        cooldown_days: i64,
    ) -> Result<bool> {
        let normalized = normalize_question_text(question_text);
        let cutoff = (Utc::now() - chrono::Duration::days(cooldown_days))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        self.run(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM questions
                    WHERE normalized_text = ?1 AND asked_at >= ?2
                 )",
                params![normalized, cutoff],
                |r| r.get::<_, bool>(0),
            )?)
        })
        .await
    }

    /// When a question matching `question_text` (by normalized text) was
    /// last asked, if ever. Used to break ties among duplicate candidates
    /// in favour of whichever has gone longest without being repeated,
    /// rather than accepting whichever duplicate happened to be drawn last.
    pub async fn question_last_asked_at(
        &self,
        question_text: &str,
    ) -> Result<Option<DateTime<Utc>>> {
        let normalized = normalize_question_text(question_text);
        self.run(move |conn| {
            let raw: Option<String> = conn.query_row(
                "SELECT MAX(asked_at) FROM questions WHERE normalized_text = ?1",
                params![normalized],
                |r| r.get(0),
            )?;
            Ok(raw.and_then(|s| {
                DateTime::parse_from_rfc3339(&s)
                    .ok()
                    .map(|dt| dt.with_timezone(&Utc))
            }))
        })
        .await
    }

    pub async fn category_group_counts(&self) -> Result<Vec<(String, i64)>> {
        self.run(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT COALESCE(category_group, category) AS group_name,
                        COUNT(*) AS questions_asked
                 FROM questions
                 GROUP BY group_name",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| anyhow::anyhow!(e))
        })
        .await
    }

    pub async fn recent_category_groups(&self, limit: usize) -> Result<Vec<String>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.run(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT COALESCE(category_group, category)
                 FROM questions
                 ORDER BY asked_at DESC, id DESC
                 LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], |r| r.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(anyhow::Error::from)
        })
        .await
    }
}

// ── Monthly leaderboard ──────────────────────────────────────────────────────

impl Db {
    pub async fn monthly_leaderboard(
        &self,
        start_utc: DateTime<Utc>,
        end_utc: DateTime<Utc>,
    ) -> Result<Vec<MonthlyLeaderboardEntry>> {
        let start = start_utc.to_rfc3339_opts(SecondsFormat::Millis, true);
        let end = end_utc.to_rfc3339_opts(SecondsFormat::Millis, true);
        let entries = self
            .run(move |conn| {
                let mut stmt = conn.prepare_cached(
                    "SELECT rs.user_id,
                        p.display_name,
                        SUM(rs.correct_count) AS total_correct,
                        SUM(rs.total_count) AS total_questions,
                        COUNT(*) AS rounds_played
                 FROM round_scores rs
                 JOIN rounds r ON r.id = rs.round_id
                 LEFT JOIN players p ON p.user_id = rs.user_id
                 WHERE r.ended_at IS NOT NULL
                   AND r.started_at >= ?1
                   AND r.started_at < ?2
                 GROUP BY rs.user_id, p.display_name",
                )?;
                let rows = stmt.query_map(params![start, end], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(anyhow::Error::from)
            })
            .await?;
        Ok(rank_entries(entries))
    }

    pub async fn question_count_between(
        &self,
        start_utc: DateTime<Utc>,
        end_utc: DateTime<Utc>,
    ) -> Result<i64> {
        let start = start_utc.to_rfc3339_opts(SecondsFormat::Millis, true);
        let end = end_utc.to_rfc3339_opts(SecondsFormat::Millis, true);
        self.run(move |conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*)
                 FROM questions q
                 JOIN rounds r ON r.id = q.round_id
                 WHERE r.started_at >= ?1 AND r.started_at < ?2",
                params![start, end],
                |r| r.get(0),
            )?)
        })
        .await
    }

    /// Atomically claim a month for posting. A stale claim can be reclaimed;
    /// Matrix's deterministic transaction ID makes that retry idempotent.
    pub async fn try_claim_monthly_post(&self, period: &str, transaction_id: &str) -> Result<bool> {
        let period = period.to_owned();
        let transaction_id = transaction_id.to_owned();
        self.run(move |conn| {
            let tx = conn.transaction()?;
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO monthly_leaderboard_posts
                    (period, transaction_id)
                 VALUES (?1, ?2)",
                params![period, transaction_id],
            )?;
            let claimed = if inserted == 1 {
                true
            } else {
                tx.execute(
                    "UPDATE monthly_leaderboard_posts
                     SET claimed_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                     WHERE period = ?1
                       AND posted_at IS NULL
                       AND claimed_at < strftime(
                           '%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes'
                       )",
                    params![period],
                )? == 1
            };
            tx.commit()?;
            Ok(claimed)
        })
        .await
    }

    /// Whether the leaderboard of `period` is posted.
    pub async fn monthly_post_done(&self, period: &str) -> Result<bool> {
        let period = period.to_owned();
        self.run(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM monthly_leaderboard_posts
                               WHERE period = ?1 AND posted_at IS NOT NULL)",
                params![period],
                |row| row.get::<_, bool>(0),
            )?)
        })
        .await
    }

    pub async fn complete_monthly_post(&self, period: &str, event_id: &str) -> Result<()> {
        let period = period.to_owned();
        let event_id = event_id.to_owned();
        self.run(move |conn| {
            conn.execute(
                "UPDATE monthly_leaderboard_posts
                 SET posted_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
                     matrix_event_id = ?2
                 WHERE period = ?1",
                params![period, event_id],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn release_monthly_post(&self, period: &str) -> Result<()> {
        let period = period.to_owned();
        self.run(move |conn| {
            conn.execute(
                "DELETE FROM monthly_leaderboard_posts
                 WHERE period = ?1 AND posted_at IS NULL",
                params![period],
            )?;
            Ok(())
        })
        .await
    }
}

fn rank_entries(entries: Vec<(String, Option<String>, i64, i64, i64)>) -> Vec<LeaderboardEntry> {
    let mut result: Vec<_> = entries
        .into_iter()
        .map(
            |(user_id, display_name, correct, total, rounds)| LeaderboardEntry {
                user_id,
                display_name,
                total_correct: correct,
                total_questions: total,
                rounds_played: rounds,
                wilson_score: wilson_lower_bound(correct, total),
            },
        )
        .collect();
    result.sort_by(|a, b| {
        b.wilson_score
            .partial_cmp(&a.wilson_score)
            .unwrap_or(std::cmp::Ordering::Equal)
            // Same lower bound, more evidence behind it.
            .then(b.total_questions.cmp(&a.total_questions))
            // Only a stable order within a tie: ties share a rank when shown
            // (see `leaderboard::shared_ranks`).
            .then(a.user_id.cmp(&b.user_id))
    });
    result
}

// ── Extended stats queries ────────────────────────────────────────────────────

impl Db {
    /// Per-balanced-group question counts and answer accuracy.
    pub async fn category_stats(&self) -> Result<Vec<CategoryStat>> {
        self.run(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT
                     COALESCE(category_group, category)        AS group_name,
                     COUNT(*)                            AS questions_asked,
                     COALESCE(SUM(n_answers_received),0) AS total_answers,
                     COALESCE(SUM(n_correct),0)          AS correct_answers
                 FROM questions
                 GROUP BY group_name
                 ORDER BY questions_asked DESC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(CategoryStat {
                    category: r.get(0)?,
                    questions_asked: r.get(1)?,
                    total_answers: r.get(2)?,
                    correct_answers: r.get(3)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| anyhow::anyhow!(e))
        })
        .await
    }

    /// Average seconds from question post to correct answer, per user.
    /// Only includes users with at least 3 correct answers.
    pub async fn speed_leaderboard(&self) -> Result<Vec<SpeedEntry>> {
        self.run(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT
                     a.user_id,
                     AVG((julianday(a.submitted_at) - julianday(q.asked_at)) * 86400.0) AS avg_secs,
                     COUNT(*) AS sample_count
                 FROM answers a
                 JOIN questions q ON a.question_id = q.id
                 WHERE a.is_correct = 1
                   AND a.submitted_at > q.asked_at
                 GROUP BY a.user_id
                 HAVING COUNT(*) >= 3
                 ORDER BY avg_secs ASC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(SpeedEntry {
                    user_id: r.get(0)?,
                    avg_secs: r.get(1)?,
                    sample_count: r.get(2)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| anyhow::anyhow!(e))
        })
        .await
    }

    /// Users with 1 or 2 correct answers: close to the 3-sample speed threshold.
    pub async fn speed_near_threshold(&self) -> Result<Vec<SpeedNearEntry>> {
        self.run(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT a.user_id, COUNT(*) AS correct_count
                 FROM answers a
                 JOIN questions q ON a.question_id = q.id
                 WHERE a.is_correct = 1
                   AND a.submitted_at > q.asked_at
                 GROUP BY a.user_id
                 HAVING COUNT(*) < 3
                 ORDER BY correct_count DESC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(SpeedNearEntry {
                    user_id: r.get(0)?,
                    correct_count: r.get(1)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| anyhow::anyhow!(e))
        })
        .await
    }

    /// Per-balanced-group accuracy for a single user (groups with ≥ 2 answers).
    pub async fn user_category_stats(&self, user_id: &str) -> Result<Vec<UserCategoryStat>> {
        let user_id = user_id.to_owned();
        self.run(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT
                     COALESCE(q.category_group, q.category) AS group_name,
                     COUNT(*)         AS answered,
                     SUM(a.is_correct) AS correct
                 FROM answers a
                 JOIN questions q ON a.question_id = q.id
                 WHERE a.user_id = ?1
                 GROUP BY group_name
                 HAVING COUNT(*) >= 2
                 ORDER BY CAST(SUM(a.is_correct) AS REAL) / COUNT(*) DESC",
            )?;
            let rows = stmt.query_map(params![user_id], |r| {
                Ok(UserCategoryStat {
                    category: r.get(0)?,
                    answered: r.get(1)?,
                    correct: r.get(2)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| anyhow::anyhow!(e))
        })
        .await
    }

    /// Average seconds from question post to correct answer for a single user.
    /// Returns `None` if the user has fewer than 3 correct answers with timing data.
    pub async fn user_speed(&self, user_id: &str) -> Result<Option<(f64, i64)>> {
        let user_id = user_id.to_owned();
        self.run(move |conn| {
            let result = conn.query_row(
                "SELECT
                     AVG((julianday(a.submitted_at) - julianday(q.asked_at)) * 86400.0),
                     COUNT(*)
                 FROM answers a
                 JOIN questions q ON a.question_id = q.id
                 WHERE a.user_id = ?1
                   AND a.is_correct = 1
                   AND a.submitted_at > q.asked_at",
                params![user_id],
                |r| Ok((r.get::<_, Option<f64>>(0)?, r.get::<_, i64>(1)?)),
            )?;
            match result {
                (Some(avg), n) if n >= 3 => Ok(Some((avg, n))),
                _ => Ok(None),
            }
        })
        .await
    }
}

// ── Reset ─────────────────────────────────────────────────────────────────────

impl Db {
    pub async fn reset_stats(&self) -> Result<()> {
        self.run(|conn| {
            conn.execute_batch(
                "DELETE FROM answers;
                 DELETE FROM round_scores;
                 DELETE FROM questions;
                 DELETE FROM rounds;
                 DELETE FROM players;",
            )?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use chrono::{TimeZone, Utc};

    use super::*;

    async fn test_db() -> Db {
        let db = open(Path::new(":memory:")).await.unwrap();
        db
    }

    /// Insert a question via the normal `insert_question` path (so
    /// `normalized_text` is computed exactly as production code computes
    /// it), backdating `asked_at` to `age_days` ago. Returns the round id.
    async fn insert_question_aged(db: &Db, text: &str, age_days: i64) -> i64 {
        let round_id = db
            .create_round(&RoundParams {
                room_id: "!room:example.org",
                n_questions_planned: 1,
                triggered_by: "test",
                config_answer_timeout: 30,
                config_questions_per_round: 1,
                config_timezone: "UTC",
                config_category_id: None,
                config_difficulty: None,
            })
            .await
            .unwrap();
        db.insert_question(&QuestionParams {
            round_id,
            question_num: 1,
            matrix_event_id: None,
            category: "General Knowledge",
            category_group: "General Knowledge",
            difficulty: "easy",
            question_text: text,
            choices: &[
                "a".to_owned(),
                "b".to_owned(),
                "c".to_owned(),
                "d".to_owned(),
            ],
            correct_index: 0,
            correct_answer_text: "a",
            answer_timeout_secs: 30,
        })
        .await
        .unwrap();
        if age_days != 0 {
            let asked_at = (Utc::now() - chrono::Duration::days(age_days))
                .to_rfc3339_opts(SecondsFormat::Millis, true);
            db.run(move |conn| {
                conn.execute(
                    "UPDATE questions SET asked_at = ?1 WHERE round_id = ?2",
                    params![asked_at, round_id],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        }
        round_id
    }

    #[tokio::test]
    async fn exact_duplicate_is_recently_asked() {
        let db = test_db().await;
        insert_question_aged(&db, "Who painted the Mona Lisa?", 0).await;

        assert!(db
            .question_recently_asked("Who painted the Mona Lisa?", 60)
            .await
            .unwrap());
        // Case/whitespace-insensitive too.
        assert!(db
            .question_recently_asked("  who painted the mona lisa?  ", 60)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn near_duplicate_punctuation_variant_is_recently_asked() {
        let db = test_db().await;
        insert_question_aged(&db, r#"Who painted "The Starry Night"?"#, 0).await;

        // Same fact, quoted differently: must still be caught so the bot
        // doesn't ask what is effectively the same question twice.
        assert!(db
            .question_recently_asked("Who painted the Starry Night?", 60)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn unrelated_question_is_not_recently_asked() {
        let db = test_db().await;
        insert_question_aged(&db, "Who painted the Mona Lisa?", 0).await;

        assert!(!db
            .question_recently_asked("What is the capital of France?", 60)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn question_ages_out_of_the_cooldown_and_becomes_reusable() {
        let db = test_db().await;
        insert_question_aged(&db, "Who painted the Mona Lisa?", 90).await;

        // Asked 90 days ago; a 60-day cooldown must not still block it.
        // This is the reuse policy that keeps small category pools from
        // permanently exhausting.
        assert!(!db
            .question_recently_asked("Who painted the Mona Lisa?", 60)
            .await
            .unwrap());
        // But a longer cooldown still catches it.
        assert!(db
            .question_recently_asked("Who painted the Mona Lisa?", 120)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn last_asked_at_reports_the_most_recent_occurrence() {
        let db = test_db().await;
        insert_question_aged(&db, "Who painted the Mona Lisa?", 40).await;
        insert_question_aged(&db, "Who painted the Mona Lisa?", 5).await;

        let last = db
            .question_last_asked_at("Who painted the Mona Lisa?")
            .await
            .unwrap()
            .expect("should have a last-asked timestamp");
        let age = Utc::now() - last;
        assert!(age.num_days() <= 6, "expected ~5 days old, got {age:?}");
    }

    #[tokio::test]
    async fn history_survives_a_simulated_restart() {
        // Not ":memory:". A real file, closed and reopened, to prove
        // dedup history is backed by disk rather than lost on process
        // restart.
        let path = std::env::temp_dir().join(format!(
            "quiz-bot-test-restart-{}-{}.db",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));

        {
            let db = open(&path).await.unwrap();
            insert_question_aged(&db, "Who painted the Mona Lisa?", 0).await;
        } // `db` dropped here: simulates the process exiting.

        {
            let db = open(&path).await.unwrap();
            assert!(
                db.question_recently_asked("Who painted the Mona Lisa?", 60)
                    .await
                    .unwrap(),
                "dedup history must persist across a restart"
            );
        }

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[tokio::test]
    async fn concurrent_question_checks_and_inserts_do_not_corrupt_state() {
        let db = Arc::new(test_db().await);

        let mut handles = Vec::new();
        for i in 0..10 {
            let db = Arc::clone(&db);
            handles.push(tokio::spawn(async move {
                let text = format!("Concurrent question {}", i % 3);
                let _ = db.question_recently_asked(&text, 60).await.unwrap();
                insert_question_aged(&db, &text, 0).await;
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        // All 10 inserts must have landed: concurrent access must not
        // silently drop or corrupt rows.
        assert_eq!(db.question_count().await.unwrap(), 10);
        for i in 0..3 {
            let text = format!("Concurrent question {i}");
            assert!(db.question_recently_asked(&text, 60).await.unwrap());
        }
    }

    #[tokio::test]
    async fn monthly_post_claim_is_idempotent() {
        let db = test_db().await;
        assert!(db
            .try_claim_monthly_post("2026-07", "monthly-2026-07")
            .await
            .unwrap());
        assert!(!db
            .try_claim_monthly_post("2026-07", "monthly-2026-07")
            .await
            .unwrap());

        db.complete_monthly_post("2026-07", "$event").await.unwrap();
        db.release_monthly_post("2026-07").await.unwrap();
        assert!(!db
            .try_claim_monthly_post("2026-07", "monthly-2026-07")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn monthly_leaderboard_respects_half_open_month_bounds_and_ties() {
        let db = test_db().await;
        db.run(|conn| {
            conn.execute_batch(
                "INSERT INTO players (user_id, display_name) VALUES
                    ('@alice:example.org', 'Alice'),
                    ('@bob:example.org', 'Bob');
                 INSERT INTO rounds
                    (id, room_id, started_at, ended_at, n_questions_planned,
                     n_questions_actual, triggered_by)
                 VALUES
                    (1, '!room:example.org', '2026-06-30T23:59:59.000Z',
                     '2026-07-01T00:05:00.000Z', 5, 5, 'test'),
                    (2, '!room:example.org', '2026-07-01T00:00:00.000Z',
                     '2026-07-01T00:05:00.000Z', 5, 5, 'test'),
                    (3, '!room:example.org', '2026-07-31T23:59:59.000Z',
                     '2026-08-01T00:05:00.000Z', 5, 5, 'test'),
                    (4, '!room:example.org', '2026-08-01T00:00:00.000Z',
                     '2026-08-01T00:05:00.000Z', 5, 5, 'test');
                 INSERT INTO round_scores
                    (round_id, user_id, correct_count, total_count)
                 VALUES
                    (1, '@alice:example.org', 5, 5),
                    (2, '@alice:example.org', 4, 5),
                    (3, '@bob:example.org', 4, 5),
                    (4, '@alice:example.org', 5, 5);",
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let start = Utc.with_ymd_and_hms(2026, 7, 1, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 8, 1, 0, 0, 0).unwrap();
        let entries = db.monthly_leaderboard(start, end).await.unwrap();

        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].total_correct, 4);
        assert_eq!(entries[1].total_correct, 4);
        assert_eq!(entries[0].display_name.as_deref(), Some("Alice"));
        assert_eq!(entries[1].display_name.as_deref(), Some("Bob"));
    }

    #[tokio::test]
    async fn monthly_and_all_time_rank_by_wilson_score() {
        let db = test_db().await;
        db.run(|conn| {
            conn.execute_batch(
                "INSERT INTO rounds
                    (id, room_id, started_at, ended_at, n_questions_planned,
                     n_questions_actual, triggered_by)
                 VALUES
                    (1, '!room:example.org', '2026-07-10T12:00:00.000Z',
                     '2026-07-10T12:05:00.000Z', 100, 100, 'test');
                 INSERT INTO round_scores
                    (round_id, user_id, correct_count, total_count)
                 VALUES
                    (1, '@lucky:example.org', 5, 5),
                    (1, '@veteran:example.org', 80, 100);",
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let start = Utc.with_ymd_and_hms(2026, 7, 1, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 8, 1, 0, 0, 0).unwrap();
        let monthly = db.monthly_leaderboard(start, end).await.unwrap();
        let all_time = db.leaderboard().await.unwrap();

        assert_eq!(monthly[0].user_id, "@veteran:example.org");
        assert_eq!(all_time[0].user_id, "@veteran:example.org");
        assert!(monthly[0].wilson_score > monthly[1].wilson_score);
        assert!(all_time[0].wilson_score > all_time[1].wilson_score);
    }

    #[tokio::test]
    async fn player_display_names_omits_unset_names() {
        let db = test_db().await;
        db.upsert_player("@alice:example.org", Some("Alice"))
            .await
            .unwrap();
        db.upsert_player("@ghost:example.org", None).await.unwrap();

        let names = db.player_display_names().await.unwrap();

        assert_eq!(
            names.get("@alice:example.org").map(String::as_str),
            Some("Alice")
        );
        assert!(!names.contains_key("@ghost:example.org"));
    }

    fn triviaqa_row(question: &str, answer: &str) -> TriviaQaImportRow {
        TriviaQaImportRow {
            question_text: question.to_owned(),
            correct_answer: answer.to_owned(),
            aliases: vec![],
        }
    }

    #[tokio::test]
    async fn triviaqa_ingest_skips_duplicate_question_text() {
        let db = test_db().await;
        let n = db
            .insert_triviaqa_entries(vec![
                triviaqa_row("Who painted the Mona Lisa?", "Leonardo da Vinci"),
                triviaqa_row("Who painted the Mona Lisa?", "Leonardo da Vinci"), // dup
                triviaqa_row("What is the capital of France?", "Paris"),
            ])
            .await
            .unwrap();

        assert_eq!(n, 2, "the duplicate question_text must be skipped");
        assert_eq!(db.triviaqa_pool_count().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn unclassified_rows_are_found_until_classified_by_the_current_version() {
        let db = test_db().await;
        assert!(db.triviaqa_unclassified(2, 10).await.unwrap().is_empty());
        db.insert_triviaqa_entries(vec![
            triviaqa_row("Who painted the Mona Lisa?", "Leonardo da Vinci"),
            triviaqa_row("What is the capital of France?", "Paris"),
        ])
        .await
        .unwrap();

        let rows = db.triviaqa_unclassified(2, 10).await.unwrap();
        assert_eq!(rows.len(), 2);
        let mona = rows
            .iter()
            .find(|r| r.question_text.contains("Mona"))
            .unwrap();
        let paris = rows.iter().find(|r| r.correct_answer == "Paris").unwrap();

        let distractors = vec![
            "Michelangelo".to_owned(),
            "Raphael".to_owned(),
            "Donatello".to_owned(),
        ];
        db.save_triviaqa_generation(mona.id, 2, "Art", "medium", &distractors)
            .await
            .unwrap();
        // An older prompt's result counts as unclassified.
        db.save_triviaqa_generation(paris.id, 1, "Geography", "easy", &distractors)
            .await
            .unwrap();
        let rows = db.triviaqa_unclassified(2, 10).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].correct_answer, "Paris");

        // Rejected rows are never offered again.
        assert!(db.reject_triviaqa(paris.id, 2, "time-bound").await.unwrap());
        assert!(db.triviaqa_unclassified(2, 10).await.unwrap().is_empty());
        assert!(!db.reject_triviaqa(9999, 2, "x").await.unwrap());
    }

    #[tokio::test]
    async fn ready_rows_filter_by_version_group_and_difficulty() {
        let db = test_db().await;
        db.insert_triviaqa_entries(vec![
            triviaqa_row("Who painted the Mona Lisa?", "Leonardo da Vinci"),
            triviaqa_row("What is the capital of France?", "Paris"),
            triviaqa_row("Which team will win in 2030?", "Nobody knows"),
        ])
        .await
        .unwrap();
        let rows = db.triviaqa_unclassified(2, 10).await.unwrap();
        let id = |needle: &str| {
            rows.iter()
                .find(|r| r.question_text.contains(needle))
                .unwrap()
                .id
        };
        let d = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        db.save_triviaqa_generation(id("Mona"), 2, "Art", "medium", &d)
            .await
            .unwrap();
        db.save_triviaqa_generation(id("France"), 2, "Geography", "easy", &d)
            .await
            .unwrap();
        db.reject_triviaqa(id("2030"), 2, "time-bound")
            .await
            .unwrap();

        let all = db.triviaqa_ready(2, &[], None, 10).await.unwrap();
        assert_eq!(all.len(), 2, "rejected rows are not ready");
        let geo = db
            .triviaqa_ready(2, &["Geography"], None, 10)
            .await
            .unwrap();
        assert_eq!(geo.len(), 1);
        assert_eq!(geo[0].correct_answer, "Paris");
        assert_eq!(geo[0].distractors, Some(d.clone()));
        let easy = db.triviaqa_ready(2, &[], Some("easy"), 10).await.unwrap();
        assert_eq!(easy.len(), 1);
        assert!(db
            .triviaqa_ready(2, &["Sports"], None, 10)
            .await
            .unwrap()
            .is_empty());
        assert!(
            db.triviaqa_ready(3, &[], None, 10)
                .await
                .unwrap()
                .is_empty(),
            "older version"
        );

        let stats = db.triviaqa_stats(2).await.unwrap();
        assert_eq!((stats.total, stats.ready, stats.rejected), (3, 2, 1));
        assert_eq!(stats.by_group.len(), 2);
        assert_eq!(
            db.triviaqa_row(id("Mona"))
                .await
                .unwrap()
                .unwrap()
                .category_group
                .as_deref(),
            Some("Art")
        );
    }
}
