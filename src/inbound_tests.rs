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

struct Quiz {
    server: Homeserver,
    bot: Bot,
    ctx: BotContext,
    inbound: mxbot_common::dispatch::Inbound,
    store: PathBuf,
}

impl Drop for Quiz {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.store);
    }
}

fn room(id: &str) -> &RoomId {
    <&RoomId>::try_from(id).unwrap()
}

/// The bot in the quiz room, another room and an admin's direct chat, a question `$q` open
/// with four answers, receiving as `main` does.
async fn quiz_bot() -> Quiz {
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
    let db = Arc::new(db::Db::open(&store.join("quiz.db")).await.unwrap());
    db.migrate().await.unwrap();
    let config: Config = toml::from_str(CONFIG).unwrap();
    let settings = Settings::load(
        store.join("settings.json"),
        config::QuizSettings::from_config(&config),
    )
    .await
    .unwrap();
    let ctx = BotContext {
        state: Arc::new(Mutex::new(State::default())),
        state_path: store.join("state.json"),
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
