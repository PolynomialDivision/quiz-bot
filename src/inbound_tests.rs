//! What reaches the bot and what it answers or counts, against the mock homeserver.

use std::collections::HashMap;

use super::*;
use mxbot_common::{
    matrix_sdk::ruma::{
        event_id, events::room::message::RoomMessageEventContentWithoutRelation,
        events::AnySyncTimelineEvent, serde::Raw, MilliSecondsSinceUnixEpoch, OwnedEventId, RoomId,
        TransactionId, UserId,
    },
    testing::{deliver, events, security, Homeserver},
};

const QUIZ: &str = "!quiz:example.org";
const ELSEWHERE: &str = "!elsewhere:example.org";
const ADMIN_DM: &str = "!admin-dm:example.org";
const ADMIN: &str = "@admin:example.org";
const ALICE: &str = "@alice:example.org";
const BOB: &str = "@bob:example.org";
const CAROL: &str = "@carol:example.org";

const CONFIG: &str = r#"
    [matrix]
    homeserver   = "http://localhost"
    user_id      = "@bot:example.org"
    access_token = "test-token"
    device_id    = "TESTDEV"

    [schedule]
    room_id    = "!quiz:example.org"
    quiz_times = ["12:00"]
"#;

pub(crate) struct Quiz {
    pub(crate) server: Homeserver,
    pub(crate) bot: Bot,
    pub(crate) ctx: BotContext,
    inbound: mxbot_common::dispatch::Inbound,
    pub(crate) store: PathBuf,
}

impl Drop for Quiz {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// A cache full of questions that cannot be asked (malformed here; the same way goes one of
/// a category excluded since it was cached): the picker says so, it panicked before.
#[tokio::test]
async fn a_cache_of_questions_that_cannot_be_asked_is_an_error_not_a_panic() {
    let quiz = quiz_bot().await;
    let malformed = crate::state::FetchedQuestion {
        category: String::new(),
        difficulty: "easy".to_owned(),
        question: "?".to_owned(),
        correct_answer: "a".to_owned(),
        incorrect_answers: vec![],
    };
    quiz.ctx
        .state
        .change(|state| state.cached_questions = std::iter::repeat_n(malformed, 31).collect())
        .await
        .unwrap();
    let error = crate::fetcher::next_question(&quiz.ctx, crate::config::QuestionSource::Opentdb)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("31 cached questions"), "{error}");
    assert!(quiz
        .ctx
        .state
        .read(|state| state.cached_questions.is_empty()));
}

/// The bot in the quiz room, another room and an admin's direct chat, a question `$q` open
/// with four answers, receiving as `main` does.
async fn quiz_bot() -> Quiz {
    quiz_bot_with(CONFIG).await
}

/// [`quiz_bot`] with `config` as its config file.
pub(crate) async fn quiz_bot_with(config: &str) -> Quiz {
    let server = Homeserver::new().await;
    let store = std::env::temp_dir().join(format!("quiz-inbound-{}", TransactionId::new()));
    let bot = server
        .start_bot(
            &store,
            &security(
                "admin_users = [\"@admin:example.org\"]\nallowed_rooms = \"all\"\n[admin_dm]\nrequire_encryption = false",
            ),
        )
        .await
        .unwrap();
    server.join(&bot, room(QUIZ)).await;
    server.join(&bot, room(ELSEWHERE)).await;
    server
        .admin_dm(&bot, room(ADMIN_DM), &UserId::parse(ADMIN).unwrap())
        .await;
    server.accept_sends().await;
    let db = Arc::new(db::open(&store.join("quiz.db")).await.unwrap());
    let config: Config = toml::from_str(config).unwrap();
    let zone = mxbot_common::clock::Zone::or_env(config.schedule.timezone).unwrap();
    let settings = Settings::load(
        store.join("settings.json"),
        config::QuizSettings::from_config(&config),
    )
    .await
    .unwrap();
    let ctx = BotContext {
        state: mxbot_common::persist::JsonFile::open(
            store.join("state.json"),
            mxbot_common::persist::IfDamaged::Fail,
        )
        .await
        .unwrap(),
        config: Arc::new(config),
        admin_users: bot.admins().clone(),
        room_id: room(QUIZ).to_owned(),
        active_quiz: Arc::new(Mutex::new(Some(quiz::ActiveQuiz {
            event_id: event_id!("$q").to_owned(),
            answers: HashMap::new(),
            correct_index: 1,
            n_choices: 4,
        }))),
        quiz_run_lock: Arc::new(Mutex::new(())),
        zone,
        client: bot.client.clone(),
        db,
        settings,
    };
    let inbound = inbound(&bot, &ctx).start().await.unwrap();
    Quiz {
        server,
        bot,
        ctx,
        inbound,
        store,
    }
}

impl Quiz {
    /// `events` in `room`, one sync, handled.
    async fn deliver(&self, room_id: &str, events: Vec<Raw<AnySyncTimelineEvent>>) {
        deliver(
            self.server.server(),
            &self.bot.client,
            &self.inbound,
            room(room_id),
            events,
        )
        .await;
    }

    /// What the bot sent, as (room, first line, relation type), sorted.
    async fn sent(&self) -> Vec<(String, String, String)> {
        let mut sent: Vec<_> = self
            .server
            .sent()
            .await
            .into_iter()
            .map(|sent| {
                (
                    sent.room.to_string(),
                    sent.first_line().to_owned(),
                    sent.rel_type().unwrap_or("-").to_owned(),
                )
            })
            .collect();
        sent.sort();
        sent
    }

    /// The answers to the open question: (who, choice, how), sorted.
    async fn answers(&self) -> Vec<(String, u8, &'static str)> {
        let active = self.ctx.active_quiz.lock().await;
        let mut answers: Vec<_> = active
            .as_ref()
            .unwrap()
            .answers
            .iter()
            .map(|(who, record)| (who.clone(), record.choice, record.source))
            .collect();
        answers.sort();
        answers
    }
}

fn from(
    room_id: &str,
    sender: &str,
) -> mxbot_common::testing::sdk_test::event_factory::EventFactory {
    events(room(room_id), &UserId::parse(sender).unwrap())
}

fn line(room: &str, first: &str, rel: &str) -> (String, String, String) {
    (room.to_owned(), first.to_owned(), rel.to_owned())
}

const HELP: &str = "🧠 Quiz Bot";
const NOT_ADMIN: &str = "⛔ Only admins can do that.";

#[tokio::test]
async fn what_the_bot_answers_and_what_not() {
    let quiz = quiz_bot().await;
    let own = quiz.bot.user_id.to_string();
    let alice = from(QUIZ, ALICE);
    let two_days_ago = from(QUIZ, ALICE)
        .server_ts(u64::from(MilliSecondsSinceUnixEpoch::now().0) - 2 * 24 * 3600 * 1000);
    quiz.deliver(
        QUIZ,
        vec![
            alice
                .text_msg("!help")
                .event_id(event_id!("$help"))
                .into_raw_sync(),
            from(QUIZ, &own)
                .text_msg("!help")
                .event_id(event_id!("$own"))
                .into_raw_sync(),
            alice
                .text_msg("* !help")
                .edit(
                    event_id!("$help"),
                    RoomMessageEventContentWithoutRelation::text_plain("!help"),
                )
                .event_id(event_id!("$edit"))
                .into_raw_sync(),
            alice
                .text_msg("> <@bob:example.org> !help\n\n!help")
                .event_id(event_id!("$reply"))
                .into_raw_sync(),
            alice
                .notice("!help")
                .event_id(event_id!("$notice"))
                .into_raw_sync(),
            alice
                .text_msg("help")
                .event_id(event_id!("$no-bang"))
                .into_raw_sync(),
            two_days_ago
                .text_msg("!HELP")
                .event_id(event_id!("$old"))
                .into_raw_sync(),
            alice
                .text_msg("!resetstats")
                .event_id(event_id!("$reset"))
                .into_raw_sync(),
        ],
    )
    .await;
    quiz.deliver(
        ELSEWHERE,
        vec![from(ELSEWHERE, ALICE)
            .text_msg("!help")
            .event_id(event_id!("$elsewhere"))
            .into_raw_sync()],
    )
    .await;
    // the admin's direct chat: their commands are answered there, not in a thread; the
    // console answers its own; someone else there gets nothing
    quiz.deliver(
        ADMIN_DM,
        vec![
            from(ADMIN_DM, ADMIN)
                .text_msg("!help")
                .event_id(event_id!("$dm-help"))
                .into_raw_sync(),
            from(ADMIN_DM, ADMIN)
                .text_msg("help")
                .event_id(event_id!("$dm-no-bang"))
                .into_raw_sync(),
            from(ADMIN_DM, CAROL)
                .text_msg("!help")
                .event_id(event_id!("$dm-stranger"))
                .into_raw_sync(),
        ],
    )
    .await;
    assert_eq!(
        quiz.sent().await,
        [
            line(ADMIN_DM, HELP, "-"),
            line(QUIZ, NOT_ADMIN, "m.thread"),
            line(QUIZ, HELP, "m.thread"),
            line(QUIZ, HELP, "m.thread"),
        ]
    );
    let before = quiz.server.sent().await.len();
    quiz.deliver(
        ADMIN_DM,
        vec![from(ADMIN_DM, ADMIN)
            .text_msg("!admin status")
            .event_id(event_id!("$console"))
            .into_raw_sync()],
    )
    .await;
    let console: Vec<_> = quiz.server.sent().await.split_off(before);
    assert_eq!(console.len(), 1);
    assert_eq!(console[0].room, room(ADMIN_DM));
}

#[tokio::test]
async fn from_the_admins_chat_only_their_commands_count() {
    let quiz = quiz_bot().await;
    let admin = from(ADMIN_DM, ADMIN);
    quiz.deliver(
        ADMIN_DM,
        vec![
            // a tap on the open question and text without `!`: no answer, nothing said
            admin
                .reaction(event_id!("$q"), "🇦")
                .event_id(event_id!("$dm-tap"))
                .into_raw_sync(),
            admin
                .text_msg("b")
                .event_id(event_id!("$dm-text"))
                .into_raw_sync(),
            admin
                .text_msg("* !b")
                .edit(
                    event_id!("$dm-text"),
                    RoomMessageEventContentWithoutRelation::text_plain("!b"),
                )
                .event_id(event_id!("$dm-edit"))
                .into_raw_sync(),
            // their commands are answered there
            admin
                .text_msg("!scores")
                .event_id(event_id!("$dm-scores"))
                .into_raw_sync(),
        ],
    )
    .await;
    assert_eq!(quiz.answers().await, []);
    assert_eq!(
        quiz.sent().await,
        [line(ADMIN_DM, "🤷 No scores yet.", "-")]
    );
    let before = quiz.server.sent().await.len();
    quiz.deliver(
        ADMIN_DM,
        vec![admin
            .text_msg("!admin status")
            .event_id(event_id!("$dm-console"))
            .into_raw_sync()],
    )
    .await;
    let console: Vec<_> = quiz.server.sent().await.split_off(before);
    assert_eq!(console.len(), 1);
    assert!(console[0].first_line().starts_with("🤖"), "{console:?}");
}

#[tokio::test]
async fn answers_count_on_the_open_question_in_the_quiz_room() {
    let quiz = quiz_bot().await;
    let own = quiz.bot.user_id.to_string();
    quiz.deliver(
        QUIZ,
        vec![
            from(QUIZ, ALICE)
                .text_msg("!B")
                .event_id(event_id!("$alice-text"))
                .into_raw_sync(),
            from(QUIZ, BOB)
                .reaction(event_id!("$q"), "🇨")
                .event_id(event_id!("$bob-tap"))
                .into_raw_sync(),
            // not answers: the bot's own tap, a 👍, a tap on an older question, an edit
            from(QUIZ, &own)
                .reaction(event_id!("$q"), "🇦")
                .event_id(event_id!("$own-tap"))
                .into_raw_sync(),
            from(QUIZ, CAROL)
                .reaction(event_id!("$q"), "👍")
                .event_id(event_id!("$thumb"))
                .into_raw_sync(),
            from(QUIZ, CAROL)
                .reaction(event_id!("$older"), "🇦")
                .event_id(event_id!("$older-tap"))
                .into_raw_sync(),
            from(QUIZ, CAROL)
                .text_msg("* !a")
                .edit(
                    event_id!("$alice-text"),
                    RoomMessageEventContentWithoutRelation::text_plain("!a"),
                )
                .event_id(event_id!("$edit"))
                .into_raw_sync(),
        ],
    )
    .await;
    // in another room neither a text answer nor a tap counts
    quiz.deliver(
        ELSEWHERE,
        vec![
            from(ELSEWHERE, CAROL)
                .text_msg("!a")
                .event_id(event_id!("$elsewhere-text"))
                .into_raw_sync(),
            from(ELSEWHERE, CAROL)
                .reaction(event_id!("$q"), "🇦")
                .event_id(event_id!("$elsewhere-tap"))
                .into_raw_sync(),
        ],
    )
    .await;
    assert_eq!(
        quiz.answers().await,
        [
            (ALICE.to_owned(), 1, "text"),
            (BOB.to_owned(), 2, "reaction")
        ]
    );
    assert_eq!(quiz.sent().await, []);
}

#[tokio::test]
async fn a_command_or_tap_the_server_sends_twice_is_taken_once() {
    let quiz = quiz_bot().await;
    let asked = || {
        from(QUIZ, ALICE)
            .text_msg("!help")
            .event_id(event_id!("$asked"))
            .into_raw_sync()
    };
    let tap = |key: &str| {
        from(QUIZ, BOB)
            .reaction(event_id!("$q"), key)
            .event_id(event_id!("$tap"))
            .into_raw_sync()
    };
    quiz.deliver(QUIZ, vec![asked(), tap("🇦")]).await;
    // Bob changed his answer with a second tap in between: the first one again changes
    // nothing back
    quiz.deliver(
        QUIZ,
        vec![from(QUIZ, BOB)
            .reaction(event_id!("$q"), "🇩")
            .event_id(event_id!("$tap-2"))
            .into_raw_sync()],
    )
    .await;
    quiz.deliver(QUIZ, vec![asked(), tap("🇦")]).await;
    assert_eq!(quiz.sent().await, [line(QUIZ, HELP, "m.thread")]);
    assert_eq!(quiz.answers().await, [(BOB.to_owned(), 3, "reaction")]);
}

#[tokio::test]
async fn answers_given_in_a_gap_count_on_the_open_question_once() {
    use mxbot_common::matrix_sdk::test_utils::mocks::RoomRelationsResponseTemplate;
    let quiz = quiz_bot().await;
    let own = quiz.bot.user_id.to_string();
    let now = u64::from(MilliSecondsSinceUnixEpoch::now().0);
    let tap = |sender: &str, id: &str, key: &str, ms_ago: u64| {
        from(QUIZ, sender)
            .server_ts(now - ms_ago)
            .reaction(event_id!("$q"), key)
            .event_id(OwnedEventId::try_from(id).unwrap())
    };
    // what the server has on the question, newest first: Alice's in the gap, the bot's own
    // button, Bob's from before the bot's ledger first started (the image before's business)
    quiz.server
        .server()
        .mock_room_relations()
        .expect_any_access_token()
        .match_target_event(event_id!("$q").to_owned())
        .ok(RoomRelationsResponseTemplate::default().events(vec![
            tap(ALICE, "$alice-tap", "🇧", 0).into_raw_timeline(),
            tap(&own, "$own-tap", "🇦", 0).into_raw_timeline(),
            tap(BOB, "$bob-tap", "🇨", 10 * 60_000).into_raw_timeline(),
        ]))
        .mount()
        .await;
    mxbot_common::testing::deliver_after_gap(
        quiz.server.server(),
        &quiz.bot.client,
        &quiz.inbound,
        room(QUIZ),
        "before-the-gap",
        vec![],
    )
    .await;
    let answers = || async {
        let active = quiz.ctx.active_quiz.lock().await;
        let mut answers: Vec<(String, u8, &'static str, i64)> = active
            .as_ref()
            .unwrap()
            .answers
            .iter()
            .map(|(who, r)| {
                (
                    who.clone(),
                    r.choice,
                    r.source,
                    r.submitted_at.timestamp_millis(),
                )
            })
            .collect();
        answers.sort();
        answers
    };
    // counted as the evaluation would have found it: from the server, at the server's time
    assert_eq!(
        answers().await,
        [(ALICE.to_owned(), 1, "reconciled", now as i64)]
    );
    // the same tap live and in a second gap: still once, unchanged
    quiz.deliver(QUIZ, vec![tap(ALICE, "$alice-tap", "🇧", 0).into_raw_sync()])
        .await;
    mxbot_common::testing::deliver_after_gap(
        quiz.server.server(),
        &quiz.bot.client,
        &quiz.inbound,
        room(QUIZ),
        "again",
        vec![],
    )
    .await;
    assert_eq!(
        answers().await,
        [(ALICE.to_owned(), 1, "reconciled", now as i64)]
    );
}

/// What each spelling of a command gets (first line and relation of each message the bot
/// sends, the answer it counts), from a resident and an admin in the quiz room and from the
/// admin in their direct chat, through the pipeline. Commands that would start a round or reach
/// a question source are asked only by the resident (refused).
#[tokio::test]
async fn every_command_and_its_misspellings_get_the_same_answer() {
    let quiz = quiz_bot().await;
    let everyone: &[&str] = &[
        "!scores",
        "!SCORES",
        "!Leaderboard",
        "!scores extra words",
        "  !scores  ",
        "!scores\tnow",
        "!mystats",
        "!categories",
        "!catconfig",
        "!gameinfo",
        "!fastest",
        "!help",
        "!HELP me",
        "!startquiz bogus",
        "!startquiz  BOGUS  x",
        "!triviaqa",
        "!triviaqa status",
        "!TriviaQA sample",
        "!triviaqa bogus",
        "!resetstats",
        "!resetstats Confirm",
        "!schedulequiz",
        "!schedulequiz 25:99",
        "!schedulequiz \"25:99\"",
        "!cancelquiz",
        "!cancelquiz 12:00",
        "!a",
        "!A",
        " !b ",
        "!c x",
        "!d",
        "!e",
        "!a\n",
        "!aa",
        "> <@a:x> q\n\n!a",
        "> <@a:x> q\n\n!scores",
        "!unknown",
        "!",
        "scores",
        "!scoresx",
    ];
    let residents_only: &[&str] = &[
        "!startquiz",
        "!STARTQUIZ",
        "!prefetch",
        "!triviaqa classify",
    ];
    let mut got = Vec::new();
    let mut n = 0;
    let askers = [
        ("resident", QUIZ, ALICE),
        ("admin", QUIZ, ADMIN),
        ("console", ADMIN_DM, ADMIN),
    ];
    for (body, askers) in everyone
        .iter()
        .map(|body| (body, &askers[..]))
        .chain(residents_only.iter().map(|body| (body, &askers[..1])))
    {
        for (who, room_id, sender) in askers {
            n += 1;
            let before = quiz.server.sent().await.len();
            quiz.deliver(
                room_id,
                vec![from(room_id, sender)
                    .text_msg(*body)
                    .event_id(OwnedEventId::try_from(format!("$c{n}")).unwrap())
                    .into_raw_sync()],
            )
            .await;
            let sent = quiz.server.sent().await;
            let answer = sent[before..]
                .iter()
                .map(|s| format!("{} ({})", s.first_line(), s.rel_type().unwrap_or("-")))
                .collect::<Vec<_>>()
                .join(" | ");
            let counted = {
                let mut active = quiz.ctx.active_quiz.lock().await;
                let answers = &mut active.as_mut().unwrap().answers;
                let counted = answers.get(*sender).map(|r| r.choice);
                answers.clear();
                counted
            };
            got.push(format!("{who} {body:?} => {answer} counted {counted:?}"));
        }
    }
    let want: &[&str] = &[
        r##"resident "!scores" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"admin "!scores" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"console "!scores" => 🤷 No scores yet. (-) counted None"##,
        r##"resident "!SCORES" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"admin "!SCORES" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"console "!SCORES" => 🤷 No scores yet. (-) counted None"##,
        r##"resident "!Leaderboard" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"admin "!Leaderboard" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"console "!Leaderboard" => 🤷 No scores yet. (-) counted None"##,
        r##"resident "!scores extra words" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"admin "!scores extra words" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"console "!scores extra words" => 🤷 No scores yet. (-) counted None"##,
        r##"resident "  !scores  " => 🤷 No scores yet. (m.thread) counted None"##,
        r##"admin "  !scores  " => 🤷 No scores yet. (m.thread) counted None"##,
        r##"console "  !scores  " => 🤷 No scores yet. (-) counted None"##,
        r##"resident "!scores\tnow" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"admin "!scores\tnow" => 🤷 No scores yet. (m.thread) counted None"##,
        r##"console "!scores\tnow" => 🤷 No scores yet. (-) counted None"##,
        r##"resident "!mystats" => 🤷 You haven't answered any quiz questions yet. (m.thread) counted None"##,
        r##"admin "!mystats" => 🤷 You haven't answered any quiz questions yet. (m.thread) counted None"##,
        r##"console "!mystats" => 🤷 You haven't answered any quiz questions yet. (-) counted None"##,
        r##"resident "!categories" => 🤷 No questions asked yet. (m.thread) counted None"##,
        r##"admin "!categories" => 🤷 No questions asked yet. (m.thread) counted None"##,
        r##"console "!categories" => 🤷 No questions asked yet. (-) counted None"##,
        r##"resident "!catconfig" => 📚 Categories (m.thread) counted None"##,
        r##"admin "!catconfig" => 📚 Categories (m.thread) counted None"##,
        r##"console "!catconfig" => 📚 Categories (-) counted None"##,
        r##"resident "!gameinfo" => 🧠 Quiz Bot (m.thread) counted None"##,
        r##"admin "!gameinfo" => 🧠 Quiz Bot (m.thread) counted None"##,
        r##"console "!gameinfo" => 🧠 Quiz Bot (-) counted None"##,
        r##"resident "!fastest" => ⏳ Not enough data yet. (m.thread) counted None"##,
        r##"admin "!fastest" => ⏳ Not enough data yet. (m.thread) counted None"##,
        r##"console "!fastest" => ⏳ Not enough data yet. (-) counted None"##,
        r##"resident "!help" => 🧠 Quiz Bot (m.thread) counted None"##,
        r##"admin "!help" => 🧠 Quiz Bot (m.thread) counted None"##,
        r##"console "!help" => 🧠 Quiz Bot (-) counted None"##,
        r##"resident "!HELP me" => 🧠 Quiz Bot (m.thread) counted None"##,
        r##"admin "!HELP me" => 🧠 Quiz Bot (m.thread) counted None"##,
        r##"console "!HELP me" => 🧠 Quiz Bot (-) counted None"##,
        r##"resident "!startquiz bogus" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!startquiz bogus" => 💡 Usage: !startquiz [triviaqa|opentdb|mixed] (m.thread) counted None"##,
        r##"console "!startquiz bogus" => 💡 Usage: !startquiz [triviaqa|opentdb|mixed] (-) counted None"##,
        r##"resident "!startquiz  BOGUS  x" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!startquiz  BOGUS  x" => 💡 Usage: !startquiz [triviaqa|opentdb|mixed] (m.thread) counted None"##,
        r##"console "!startquiz  BOGUS  x" => 💡 Usage: !startquiz [triviaqa|opentdb|mixed] (-) counted None"##,
        r##"resident "!triviaqa" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!triviaqa" => 🤖 TriviaQA (m.thread) counted None"##,
        r##"console "!triviaqa" => 🤖 TriviaQA (-) counted None"##,
        r##"resident "!triviaqa status" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!triviaqa status" => 🤖 TriviaQA (m.thread) counted None"##,
        r##"console "!triviaqa status" => 🤖 TriviaQA (-) counted None"##,
        r##"resident "!TriviaQA sample" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!TriviaQA sample" => ⏳ No ready TriviaQA question yet. (m.thread) counted None"##,
        r##"console "!TriviaQA sample" => ⏳ No ready TriviaQA question yet. (-) counted None"##,
        r##"resident "!triviaqa bogus" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!triviaqa bogus" => 💡 Usage: !triviaqa [status] | sample [group] | classify [n] | reject <id> (m.thread) counted None"##,
        r##"console "!triviaqa bogus" => 💡 Usage: !triviaqa [status] | sample [group] | classify [n] | reject <id> (-) counted None"##,
        r##"resident "!resetstats" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!resetstats" => ⚠️ Deletes ALL history: rounds, questions, answers, scores. (m.thread) counted None"##,
        r##"console "!resetstats" => ⚠️ Deletes ALL history: rounds, questions, answers, scores. (-) counted None"##,
        r##"resident "!resetstats Confirm" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!resetstats Confirm" => ⚠️ Deletes ALL history: rounds, questions, answers, scores. (m.thread) counted None"##,
        r##"console "!resetstats Confirm" => ⚠️ Deletes ALL history: rounds, questions, answers, scores. (-) counted None"##,
        r##"resident "!schedulequiz" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!schedulequiz" => No quizzes scheduled. (m.thread) counted None"##,
        r##"console "!schedulequiz" => No quizzes scheduled. (-) counted None"##,
        r##"resident "!schedulequiz 25:99" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!schedulequiz 25:99" => ❌ Invalid: "25:99" · use HH:MM (m.thread) counted None"##,
        r##"console "!schedulequiz 25:99" => ❌ Invalid: "25:99" · use HH:MM (-) counted None"##,
        r##"resident "!schedulequiz \"25:99\"" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!schedulequiz \"25:99\"" => ❌ Invalid: "25:99" · use HH:MM (m.thread) counted None"##,
        r##"console "!schedulequiz \"25:99\"" => ❌ Invalid: "25:99" · use HH:MM (-) counted None"##,
        r##"resident "!cancelquiz" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!cancelquiz" => Usage: !cancelquiz HH:MM (m.thread) counted None"##,
        r##"console "!cancelquiz" => Usage: !cancelquiz HH:MM (-) counted None"##,
        r##"resident "!cancelquiz 12:00" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"admin "!cancelquiz 12:00" => ⚠️ No quiz scheduled for 12:00. (m.thread) counted None"##,
        r##"console "!cancelquiz 12:00" => ⚠️ No quiz scheduled for 12:00. (-) counted None"##,
        r##"resident "!a" =>  counted Some(0)"##,
        r##"admin "!a" =>  counted Some(0)"##,
        r##"console "!a" =>  counted None"##,
        r##"resident "!A" =>  counted Some(0)"##,
        r##"admin "!A" =>  counted Some(0)"##,
        r##"console "!A" =>  counted None"##,
        r##"resident " !b " =>  counted Some(1)"##,
        r##"admin " !b " =>  counted Some(1)"##,
        r##"console " !b " =>  counted None"##,
        r##"resident "!c x" =>  counted None"##,
        r##"admin "!c x" =>  counted None"##,
        r##"console "!c x" =>  counted None"##,
        r##"resident "!d" =>  counted Some(3)"##,
        r##"admin "!d" =>  counted Some(3)"##,
        r##"console "!d" =>  counted None"##,
        r##"resident "!e" =>  counted None"##,
        r##"admin "!e" =>  counted None"##,
        r##"console "!e" =>  counted None"##,
        r##"resident "!a\n" =>  counted Some(0)"##,
        r##"admin "!a\n" =>  counted Some(0)"##,
        r##"console "!a\n" =>  counted None"##,
        r##"resident "!aa" =>  counted None"##,
        r##"admin "!aa" =>  counted None"##,
        r##"console "!aa" =>  counted None"##,
        r##"resident "> <@a:x> q\n\n!a" =>  counted None"##,
        r##"admin "> <@a:x> q\n\n!a" =>  counted None"##,
        r##"console "> <@a:x> q\n\n!a" =>  counted None"##,
        r##"resident "> <@a:x> q\n\n!scores" =>  counted None"##,
        r##"admin "> <@a:x> q\n\n!scores" =>  counted None"##,
        r##"console "> <@a:x> q\n\n!scores" =>  counted None"##,
        r##"resident "!unknown" =>  counted None"##,
        r##"admin "!unknown" =>  counted None"##,
        r##"console "!unknown" =>  counted None"##,
        r##"resident "!" =>  counted None"##,
        r##"admin "!" =>  counted None"##,
        r##"console "!" =>  counted None"##,
        r##"resident "scores" =>  counted None"##,
        r##"admin "scores" =>  counted None"##,
        r##"console "scores" =>  counted None"##,
        r##"resident "!scoresx" =>  counted None"##,
        r##"admin "!scoresx" =>  counted None"##,
        r##"console "!scoresx" =>  counted None"##,
        r##"resident "!startquiz" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"resident "!STARTQUIZ" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"resident "!prefetch" => ⛔ Only admins can do that. (m.thread) counted None"##,
        r##"resident "!triviaqa classify" => ⛔ Only admins can do that. (m.thread) counted None"##,
    ];
    assert_eq!(got, want);
}

// ── The countdown bar and the reactions on a question ─────────────────────────

/// The edits the bot sent, as (target, new body, mentions), oldest first.
async fn edits(quiz: &Quiz) -> Vec<(String, String, serde_json::Value)> {
    quiz.server
        .sent()
        .await
        .into_iter()
        .filter(|sent| sent.rel_type() == Some("m.replace"))
        .map(|sent| {
            (
                sent.content["m.relates_to"]["event_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
                sent.content["m.new_content"]["body"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
                sent.content["m.new_content"]["m.mentions"].clone(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_questions_countdown_is_edited_every_fifteen_seconds_down_to_zero() {
    let quiz = quiz_bot().await;
    let quiz_room = quiz.bot.client.get_room(room(QUIZ)).unwrap();
    // a second of 40 ms: a minute's countdown in 2.4 s
    let second = std::time::Duration::from_millis(40);
    let start = tokio::time::Instant::now();
    let event = event_id!("$q").to_owned();
    let bar = quiz::count_down(&quiz_room, &event, 60, second, |left| format!("⏳ {left}s"));
    let watch = async {
        let mut seen: Vec<((String, String, serde_json::Value), std::time::Duration)> = Vec::new();
        while seen.len() < 4 {
            for edit in edits(&quiz).await.into_iter().skip(seen.len()) {
                seen.push((edit, start.elapsed()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        seen
    };
    let ((), seen) = tokio::join!(bar, watch);

    let texts: Vec<&str> = seen.iter().map(|((_, text, _), _)| text.as_str()).collect();
    assert_eq!(texts, ["⏳ 45s", "⏳ 30s", "⏳ 15s", "⏳ 0s"]);
    for ((target, _, mentions), _) in &seen {
        assert_eq!(target, "$q");
        assert_eq!(*mentions, serde_json::json!({}), "an edit notifies nobody");
    }
    // at 15, 30, 45 and 60 seconds, every 15 seconds (a second here is 40 ms)
    for (n, (_, at)) in seen.iter().enumerate() {
        let due = second * (15 * (n as u32 + 1));
        assert!(
            *at >= due && *at < due + second * 3,
            "edit {n} at {at:?}, due {due:?}"
        );
    }
    assert_eq!(edits(&quiz).await.len(), 4, "no other edit");
}

#[tokio::test]
async fn a_command_is_answered_while_a_countdown_edit_is_on_its_way() {
    use mxbot_common::testing::wiremock::{matchers, Mock, ResponseTemplate};
    let quiz = quiz_bot().await;
    // the server takes its time with edits
    Mock::given(matchers::method("PUT"))
        .and(matchers::path_regex(r"/send/m\.room\.message/"))
        .and(matchers::body_string_contains("m.replace"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"event_id": "$edit"}))
                .set_delay(std::time::Duration::from_secs(3)),
        )
        .with_priority(1)
        .mount(quiz.server.server().server())
        .await;
    let quiz_room = quiz.bot.client.get_room(room(QUIZ)).unwrap();
    let event = event_id!("$q").to_owned();
    let second = std::time::Duration::from_millis(1);
    let bar = quiz::count_down(&quiz_room, &event, 15, second, |left| format!("⏳ {left}s"));
    let command = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let asked = tokio::time::Instant::now();
        quiz.deliver(
            QUIZ,
            vec![from(QUIZ, ALICE)
                .text_msg("!help")
                .event_id(event_id!("$help"))
                .into_raw_sync()],
        )
        .await;
        let answered = quiz
            .server
            .sent()
            .await
            .iter()
            .any(|sent| sent.first_line() == HELP);
        (answered, asked.elapsed())
    };
    let ((), (answered, took)) = tokio::join!(bar, command);
    assert!(answered, "the command is answered");
    assert!(
        took < std::time::Duration::from_secs(2),
        "not after the edit: {took:?}"
    );
}

/// A reaction on `$q` as the server has it.
fn tap(sender: &str, key: &str, ts: u64) -> serde_json::Value {
    serde_json::json!({
        "type": "m.reaction", "event_id": format!("$tap-{ts}"), "sender": sender,
        "origin_server_ts": ts, "room_id": QUIZ,
        "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": "$q", "key": key}},
    })
}

fn answer(choice: u8, source: &'static str, at_ms: i64) -> db::AnswerRecord {
    db::AnswerRecord {
        choice,
        source,
        submitted_at: chrono::DateTime::from_timestamp_millis(at_ms).unwrap(),
        changed_answer: false,
    }
}

#[tokio::test]
async fn the_reactions_on_a_question_remove_correct_and_add_answers() {
    use mxbot_common::testing::wiremock::{matchers, Mock, ResponseTemplate};
    let quiz = quiz_bot().await;
    let own = quiz.bot.user_id.to_string();
    // newest first, in two pages
    Mock::given(matchers::method("GET"))
        .and(matchers::path_regex(r"/relations/"))
        .and(matchers::query_param("from", "page-2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "chunk": [tap(BOB, "🇨", 3_000), tap("@erin:example.org", "🇩", 2_000)],
        })))
        .with_priority(1)
        .mount(quiz.server.server().server())
        .await;
    Mock::given(matchers::method("GET"))
        .and(matchers::path_regex(r"/relations/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "chunk": [tap(ALICE, "🇧", 5_000), tap(&own, "🇦", 4_500), tap(ALICE, "🇦", 4_000),
                      tap("@frank:example.org", "👍", 3_500)],
            "next_batch": "page-2",
        })))
        .with_priority(2)
        .mount(quiz.server.server().server())
        .await;
    let quiz_room = quiz.bot.client.get_room(room(QUIZ)).unwrap();
    let mut answers = HashMap::from([
        (ALICE.to_owned(), answer(0, "reaction", 1_000)),
        (CAROL.to_owned(), answer(2, "reaction", 1_000)),
        ("@dave:example.org".to_owned(), answer(0, "text", 1_000)),
    ]);
    quiz::reconcile_reactions(&quiz_room, &event_id!("$q").to_owned(), 3, &mut answers).await;
    let mut got: Vec<_> = answers
        .iter()
        .map(|(who, a)| {
            (
                who.as_str(),
                a.choice,
                a.source,
                a.submitted_at.timestamp_millis(),
                a.changed_answer,
            )
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        [
            (ALICE, 1, "reconciled", 5_000, true),
            (BOB, 2, "reconciled", 3_000, false),
            ("@dave:example.org", 0, "text", 1_000, false),
        ]
    );
}

#[tokio::test]
async fn answers_stay_as_they_are_when_the_reactions_cannot_all_be_read() {
    use mxbot_common::testing::wiremock::{matchers, Mock, ResponseTemplate};
    // page 2 fails every try: the pauses between them a millisecond, not 1, 2 and 4 s
    mxbot_common::testing::quick_retries();
    let quiz = quiz_bot().await;
    Mock::given(matchers::method("GET"))
        .and(matchers::path_regex(r"/relations/"))
        .and(matchers::query_param("from", "page-2"))
        .respond_with(
            ResponseTemplate::new(500)
                .set_body_json(serde_json::json!({"errcode": "M_UNKNOWN", "error": "no"})),
        )
        .with_priority(1)
        .mount(quiz.server.server().server())
        .await;
    Mock::given(matchers::method("GET"))
        .and(matchers::path_regex(r"/relations/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "chunk": [tap(BOB, "🇨", 3_000)], "next_batch": "page-2",
        })))
        .with_priority(2)
        .mount(quiz.server.server().server())
        .await;
    let quiz_room = quiz.bot.client.get_room(room(QUIZ)).unwrap();
    let mut answers = HashMap::from([(CAROL.to_owned(), answer(2, "reaction", 1_000))]);
    quiz::reconcile_reactions(&quiz_room, &event_id!("$q").to_owned(), 4, &mut answers).await;
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[CAROL].choice, 2);
}

/// One player's command whose answer the server takes its time with does not hold up another's
/// answer to the open question: each player has a lane of their own (in order within it).
#[tokio::test]
async fn an_answer_does_not_wait_for_another_players_slow_command() {
    use mxbot_common::testing::wiremock::{matchers, Mock, ResponseTemplate};
    let quiz = quiz_bot().await;
    Mock::given(matchers::method("PUT"))
        .and(matchers::path_regex(r"/send/m\.room\.message/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"event_id": "$help-answer"}))
                .set_delay(std::time::Duration::from_millis(1500)),
        )
        .with_priority(1)
        .mount(quiz.server.server().server())
        .await;
    let started = tokio::time::Instant::now();
    let sync = quiz.deliver(
        QUIZ,
        vec![
            from(QUIZ, BOB)
                .text_msg("!help")
                .event_id(event_id!("$bob-help"))
                .into_raw_sync(),
            from(QUIZ, ALICE)
                .reaction(event_id!("$q"), "🇧")
                .event_id(event_id!("$alice-tap"))
                .into_raw_sync(),
        ],
    );
    let counted = async {
        loop {
            let counted = {
                let active = quiz.ctx.active_quiz.lock().await;
                active
                    .as_ref()
                    .is_some_and(|q| q.answers.contains_key(ALICE))
            };
            if counted || started.elapsed() > std::time::Duration::from_secs(5) {
                return started.elapsed();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    let ((), took) = tokio::join!(sync, counted);
    assert!(
        took < std::time::Duration::from_millis(1000),
        "Alice's answer waited for Bob's command: {took:?}"
    );
    assert_eq!(quiz.answers().await, [(ALICE.to_owned(), 1, "reaction")]);
}
