use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::{delete, get},
};
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use svod_kernel::{
    AppState,
    authz::RoleModel,
    datetime::now_str,
    domain::access::{AuthUser, Role},
    error::{ApiResult, AppError},
    events::{Event, EventBus, EventModule, EventOrigin, EventTarget, Publication},
    migrations::Migration,
    platform::Port,
    plugin::{Plugin, PluginDep, PluginManifest},
    session::{CurrentUser, Session},
    storage::{PgPool, Storage, internal},
};
use svod_plugin_auth::store::UserRepo;
use svod_plugin_notifications::store::{Notification, NotificationRepo};
use utoipa::{OpenApi, ToSchema};
use uuid::Uuid;

const ID: &str = "event-notifications";
const ACTION: &str = "events.subscribe";
const MAX_POINTER_BYTES: usize = 256;
const MAX_POINTER_SEGMENTS: usize = 16;
const MAX_EQUALS_BYTES: usize = 2048;

const MIGRATIONS: &[Migration] = &[
    Migration::new(
        "0001_rules",
        "CREATE TABLE asoc_event_notification_rules (
        id uuid PRIMARY KEY,
        owner_uid text NOT NULL,
        source text NOT NULL,
        instance uuid,
        topic text NOT NULL,
        version bigint NOT NULL,
        condition text
    );
    CREATE INDEX asoc_event_notification_rules_owner_idx
        ON asoc_event_notification_rules (owner_uid, id);
    CREATE INDEX asoc_event_notification_rules_event_idx
        ON asoc_event_notification_rules (source, instance, topic, version);",
    ),
    Migration::new(
        "0002_svod_names",
        "ALTER TABLE asoc_event_notification_rules RENAME TO svod_event_notification_rules;
         ALTER INDEX asoc_event_notification_rules_owner_idx RENAME TO svod_event_notification_rules_owner_idx;
         ALTER INDEX asoc_event_notification_rules_event_idx RENAME TO svod_event_notification_rules_event_idx;",
    ),
];

diesel::table! {
    svod_event_notification_rules (id) {
        id -> Uuid,
        owner_uid -> Text,
        source -> Text,
        instance -> Nullable<Uuid>,
        topic -> Text,
        version -> BigInt,
        condition -> Nullable<Text>,
    }
}
use svod_event_notification_rules as rules;

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct Condition {
    /// JSON Pointer (RFC 6901), up to 256 bytes and 16 segments. An empty pointer selects the whole payload.
    pointer: String,
    /// Exact JSON value to compare, encoded in up to 2048 bytes. A missing path does not match null.
    #[schema(required = true)]
    equals: Value,
}

impl Condition {
    fn validate(&self) -> ApiResult<()> {
        let invalid = || AppError::BadRequest("Invalid or oversized JSON Pointer".into());
        if self.pointer.len() > MAX_POINTER_BYTES {
            return Err(invalid());
        }
        if !self.pointer.is_empty() {
            let segments = self.pointer.strip_prefix('/').ok_or_else(invalid)?;
            if segments.split('/').count() > MAX_POINTER_SEGMENTS {
                return Err(invalid());
            }
            let mut bytes = segments.bytes();
            while let Some(byte) = bytes.next() {
                if byte == b'~' && !matches!(bytes.next(), Some(b'0' | b'1')) {
                    return Err(invalid());
                }
            }
        }
        if self.equals.to_string().len() > MAX_EQUALS_BYTES {
            return Err(AppError::BadRequest(
                "Equality value exceeds 2048 bytes".into(),
            ));
        }
        Ok(())
    }

    fn matches(&self, payload: &Value) -> bool {
        payload.pointer(&self.pointer) == Some(&self.equals)
    }
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct NewRule {
    source: String,
    /// Installation UUID. Omit or set to null for a static publisher.
    instance: Option<Uuid>,
    topic: String,
    version: u32,
    /// Omit or set to null to subscribe without a payload condition.
    condition: Option<Condition>,
}

#[derive(Serialize, ToSchema)]
struct Rule {
    id: Uuid,
    source: String,
    #[schema(required = true)]
    instance: Option<Uuid>,
    topic: String,
    version: u32,
    #[schema(required = true)]
    condition: Option<Condition>,
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = rules, check_for_backend(diesel::pg::Pg))]
struct RuleRow {
    id: Uuid,
    owner_uid: String,
    source: String,
    instance: Option<Uuid>,
    topic: String,
    version: i64,
    condition: Option<String>,
}

impl RuleRow {
    fn selects(&self, event: &Publication) -> bool {
        self.source == event.source
            && self.instance == event.instance
            && self.topic == event.topic
            && self.version == i64::from(event.version)
    }

    fn condition(&self) -> ApiResult<Option<Condition>> {
        self.condition
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(internal)
    }

    fn into_rule(self) -> ApiResult<Rule> {
        let condition = self.condition()?;
        Ok(Rule {
            id: self.id,
            source: self.source,
            instance: self.instance,
            topic: self.topic,
            version: self.version.try_into().map_err(internal)?,
            condition,
        })
    }
}

fn pool(state: &AppState) -> ApiResult<PgPool> {
    state
        .require::<Storage>()
        .pool()
        .cloned()
        .ok_or_else(|| AppError::NotConfigured("Event notifications require PostgreSQL".into()))
}

async fn resolve_identity(state: &AppState, uid: &str) -> ApiResult<Option<AuthUser>> {
    let model = state.require::<RoleModel>();
    let user = state
        .require::<dyn UserRepo>()
        .find_local_user_by_uid(uid)
        .await?;
    Ok(user
        .filter(|u| u.active && model.assignable(&u.role))
        .map(|u| AuthUser {
            uid: u.id.to_string(),
            sub: u.username,
            name: u.name,
            role: Role::new(u.role),
            model: Some(model),
        }))
}

async fn active_user(state: &AppState, user: AuthUser) -> ApiResult<AuthUser> {
    if user.is_guest() || user.uid().is_empty() {
        return Err(AppError::Unauthorized);
    }
    resolve_identity(state, user.uid())
        .await?
        .ok_or(AppError::Unauthorized)
}

#[utoipa::path(
    get, path = "/api/v1/event-notifications/rules", tag = "event-notifications",
    description = "List your notification rules.",
    responses((status = 200, body = [Rule]), (status = 401))
)]
async fn list_rules(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
) -> ApiResult<Json<Vec<Rule>>> {
    let user = active_user(&state, user).await?;
    let mut conn = pool(&state)?.get().await.map_err(internal)?;
    let rows = rules::table
        .filter(rules::owner_uid.eq(user.uid()))
        .order(rules::id.asc())
        .select(RuleRow::as_select())
        .load(&mut conn)
        .await
        .map_err(internal)?;
    rows.into_iter()
        .map(RuleRow::into_rule)
        .collect::<ApiResult<_>>()
        .map(Json)
}

#[utoipa::path(
    post, path = "/api/v1/event-notifications/rules", tag = "event-notifications",
    description = "Subscribe to one publisher instance, topic and version. Requires events.subscribe on the source.",
    request_body = NewRule,
    responses(
        (status = 201, body = Rule),
        (status = 400, description = "Malformed JSON or invalid subscription",
            content((String = "text/plain"), (svod_kernel::error::ErrorBody = "application/json"))),
        (status = 401), (status = 403),
        (status = 413, body = String, content_type = "text/plain"),
        (status = 415, body = String, content_type = "text/plain"),
        (status = 422, body = String, content_type = "text/plain")
    )
)]
async fn create_rule(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Json(subscription): Json<NewRule>,
) -> ApiResult<(StatusCode, Json<Rule>)> {
    let user = active_user(&state, user).await?;
    for name in [&subscription.source, &subscription.topic] {
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(AppError::BadRequest("Invalid event source or topic".into()));
        }
    }
    svod_plugin_rbac::authorize(&state, &user, ACTION, &subscription.source).await?;
    let bus = state.require::<dyn EventBus>();
    let router = bus.router();
    if !router.definitions(&state).iter().any(|d| {
        d.source == subscription.source
            && d.topic == subscription.topic
            && d.version == subscription.version
            && d.instance == subscription.instance
    }) {
        return Err(AppError::BadRequest(
            "Source does not publish the specified event for this version".into(),
        ));
    }
    let condition = subscription
        .condition
        .as_ref()
        .map(|condition| {
            condition.validate()?;
            serde_json::to_string(condition).map_err(internal)
        })
        .transpose()?;
    let id = Uuid::new_v4();
    let mut conn = pool(&state)?.get().await.map_err(internal)?;
    diesel::insert_into(rules::table)
        .values((
            rules::id.eq(id),
            rules::owner_uid.eq(user.uid()),
            rules::source.eq(&subscription.source),
            rules::instance.eq(subscription.instance),
            rules::topic.eq(&subscription.topic),
            rules::version.eq(i64::from(subscription.version)),
            rules::condition.eq(condition),
        ))
        .execute(&mut conn)
        .await
        .map_err(internal)?;
    Ok((
        StatusCode::CREATED,
        Json(Rule {
            id,
            source: subscription.source,
            instance: subscription.instance,
            topic: subscription.topic,
            version: subscription.version,
            condition: subscription.condition,
        }),
    ))
}

#[utoipa::path(
    delete, path = "/api/v1/event-notifications/rules/{id}", tag = "event-notifications",
    description = "Delete your rule. An absent rule or one owned by another user is left unchanged.",
    params(("id" = Uuid, Path)),
    responses(
        (status = 204),
        (status = 400, description = "Invalid rule UUID", body = String, content_type = "text/plain"),
        (status = 401)
    )
)]
async fn delete_rule(
    State(state): State<AppState>,
    CurrentUser(user): CurrentUser,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let user = active_user(&state, user).await?;
    let mut conn = pool(&state)?.get().await.map_err(internal)?;
    diesel::delete(
        rules::table
            .find(id)
            .filter(rules::owner_uid.eq(user.uid())),
    )
    .execute(&mut conn)
    .await
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(OpenApi)]
#[openapi(
    paths(list_rules, create_rule, delete_rule),
    components(schemas(Rule, NewRule, Condition))
)]
struct Api;

pub struct EventNotifications;

#[async_trait::async_trait]
impl Plugin for EventNotifications {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: ID,
            name: "Personal event notifications",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: &[
                PluginDep {
                    id: "eventbus",
                    version: "0.4",
                },
                PluginDep {
                    id: "notifications",
                    version: "0.4",
                },
                PluginDep {
                    id: "rbac",
                    version: "0.1",
                },
            ],
            default_enabled: true,
            requires: &[
                Storage::NAME,
                RoleModel::NAME,
                <dyn UserRepo>::NAME,
                <dyn Session>::NAME,
                <dyn EventBus>::NAME,
                <dyn NotificationRepo>::NAME,
            ],
            provides: &[],
            features: &[ID],
        }
    }

    fn migrations(&self) -> &'static [Migration] {
        MIGRATIONS
    }

    fn routes(&self) -> Router<AppState> {
        Router::new()
            .route(
                "/event-notifications/rules",
                get(list_rules).post(create_rule),
            )
            .route("/event-notifications/rules/{id}", delete(delete_rule))
            .layer(DefaultBodyLimit::max(16 * 1024))
    }

    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        Some(Api::openapi())
    }

    fn wire(&self, state: &AppState) {
        state
            .require::<dyn EventBus>()
            .router()
            .register(Arc::new(Self));
    }
}

#[async_trait::async_trait]
impl EventModule for EventNotifications {
    fn name(&self) -> &'static str {
        ID
    }

    async fn targets(&self, state: &AppState, event: &Publication) -> ApiResult<Vec<EventTarget>> {
        // Do not inspect payloads on the publisher's request path.
        let mut conn = pool(state)?.get().await.map_err(internal)?;
        let candidates = rules::table
            .filter(rules::source.eq(&event.source))
            .filter(rules::topic.eq(&event.topic))
            .filter(rules::version.eq(i64::from(event.version)));
        let ids: Vec<Uuid> = match event.instance {
            Some(instance) => {
                candidates
                    .filter(rules::instance.eq(instance))
                    .select(rules::id)
                    .load(&mut conn)
                    .await
            }
            None => {
                candidates
                    .filter(rules::instance.is_null())
                    .select(rules::id)
                    .load(&mut conn)
                    .await
            }
        }
        .map_err(internal)?;
        Ok(ids
            .into_iter()
            .map(|id| EventTarget {
                id: ID.into(),
                instance: None,
                handler: id.to_string(),
            })
            .collect())
    }

    async fn deliver(
        &self,
        state: &AppState,
        id: Uuid,
        event: &Publication,
        target: &EventTarget,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            target.id == ID && target.instance.is_none(),
            "Invalid notification target"
        );
        let rule_id = Uuid::parse_str(&target.handler)?;
        let rule = {
            let mut conn = pool(state)?.get().await?;
            rules::table
                .find(rule_id)
                .select(RuleRow::as_select())
                .first(&mut conn)
                .await
                .optional()?
        };
        let Some(rule) = rule.filter(|rule| rule.selects(event)) else {
            return Ok(());
        };
        let Some(user) = resolve_identity(state, &rule.owner_uid).await? else {
            return Ok(());
        };
        match svod_plugin_rbac::authorize(state, &user, ACTION, &event.source).await {
            Ok(()) => {}
            Err(AppError::Unauthorized | AppError::Forbidden) => return Ok(()),
            Err(err) => return Err(err.into()),
        }
        if rule
            .condition()?
            .is_some_and(|condition| !condition.matches(&event.payload))
        {
            return Ok(());
        }
        let code = "event-notification";
        let message = format!(
            "Event {} from {} (v{})",
            event.topic, event.source, event.version
        );
        let occurred_at = now_str();
        let inserted = state
            .require::<dyn NotificationRepo>()
            .insert_once(
                id,
                user.uid(),
                Notification {
                    id: Uuid::new_v4(),
                    recipient: user.sub.clone(),
                    code: code.into(),
                    object_id: Uuid::nil(),
                    message: message.clone(),
                    occurred_at: occurred_at.clone(),
                    read: false,
                    anchor: None,
                },
            )
            .await?;
        if inserted {
            let mut live = Event::broadcast(
                "notification",
                Uuid::nil(),
                code.into(),
                message,
                String::new(),
                occurred_at,
            );
            live.origin = Some(EventOrigin {
                source: event.source.clone(),
                instance: event.instance,
                topic: event.topic.clone(),
                version: event.version,
                recipient_uid: Some(user.uid),
                recipient_group: None,
            });
            live.audience_users = vec![user.sub];
            svod_plugin_notifications::record::deliver(state, &live, &live.audience_users).await;
            state.require::<dyn EventBus>().publish(live);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn pointer_compares_escaped_paths_and_distinguishes_null_from_missing() -> ApiResult<()> {
        let condition = Condition {
            pointer: "/a~1b/~0name/0".into(),
            equals: Value::Null,
        };
        condition.validate()?;
        assert!(condition.matches(&json!({"a/b": {"~name": [null]}})));
        assert!(!condition.matches(&json!({"a/b": {"~name": []}})));
        assert!(!condition.matches(&json!({"a/b": {"~name": ["null"]}})));
        Ok(())
    }

    #[test]
    fn rejects_bad_escape_and_oversized_conditions() {
        let escaped = Condition {
            pointer: "/key~2".into(),
            equals: Value::Null,
        };
        let deep = Condition {
            pointer: "/x".repeat(MAX_POINTER_SEGMENTS + 1),
            equals: Value::Null,
        };
        let large = Condition {
            pointer: String::new(),
            equals: json!("x".repeat(MAX_EQUALS_BYTES)),
        };
        for condition in [escaped, deep, large] {
            assert!(matches!(condition.validate(), Err(AppError::BadRequest(_))));
        }
    }

    #[tokio::test]
    #[ignore = "requires SVOD_TEST_DATABASE_URL (isolated temporary tables) and no REDIS_URL"]
    async fn private_rules_use_live_accounts_and_scopes_and_deduplicate() -> anyhow::Result<()> {
        use diesel::sql_types::{Text, Uuid as SqlUuid};
        use diesel_async::{
            AsyncPgConnection, SimpleAsyncConnection,
            pooled_connection::AsyncDieselConnectionManager,
        };
        use svod_kernel::platform::Platform;
        use svod_plugin_auth::{AuthPlugin, store::LocalUserNew};
        use svod_plugin_notifications::NotificationsPlugin;
        use svod_plugin_rbac::RbacPlugin;

        anyhow::ensure!(
            svod_kernel::config::str_var("REDIS_URL").is_none(),
            "Unset REDIS_URL to test the in-process broadcast"
        );
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(std::env::var(
            "SVOD_TEST_DATABASE_URL",
        )?);
        let pool = PgPool::builder(manager).max_size(1).build()?;
        let notifications = NotificationsPlugin::core();
        let rbac = RbacPlugin::core();
        let admin_id = Uuid::new_v4();
        {
            let mut conn = pool.get().await?;
            conn.batch_execute("SET search_path TO pg_temp").await?;
            for migration in AuthPlugin::core()
                .migrations()
                .iter()
                .chain(rbac.migrations())
                .chain(notifications.migrations())
                .chain(MIGRATIONS)
            {
                // PostgreSQL skips pg_temp when resolving unqualified trigger functions.
                conn.batch_execute(
                    &migration
                        .sql
                        .replace("EXECUTE FUNCTION ", "EXECUTE FUNCTION pg_temp."),
                )
                .await?;
            }
            // The bootstrap and admin API both store local accounts in this repo.
            diesel::sql_query(
                "INSERT INTO local_users (id, username, name, password_hash, role, created_by)
                VALUES ($1, 'admin', 'Admin', 'unused', 'admin', 'bootstrap')",
            )
            .bind::<SqlUuid, _>(admin_id)
            .execute(&mut conn)
            .await?;
        }
        let storage = Arc::new(Storage::Postgres(pool.clone()));
        let mut platform = Platform::new();
        platform.provide(storage.clone());
        platform.provide(Arc::new(svod_plugin_rbac::role_model()));
        svod_plugin_auth::pg::provide(&storage, &mut platform);
        let bus = svod_plugin_eventbus::EventBusPlugin::with_channel("test:events");
        platform.provide(Arc::new(svod_kernel::plugin::StaticPermissions::new([(
            bus.manifest().id,
            bus.permissions(),
        )])?));
        rbac.provide_ports(&mut platform).await?;
        notifications.provide_ports(&mut platform).await?;
        bus.provide_ports(&mut platform).await?;
        let state = Arc::new(platform);
        let mut live = state.require::<dyn EventBus>().subscribe();
        svod_kernel::events::SystemTopic {
            source: "svod.catalog",
            topic: "object.created",
            version: 1,
        }
        .declare(&state, || json!(true));
        let member = state
            .require::<dyn UserRepo>()
            .create_local_user(LocalUserNew {
                username: "member".into(),
                name: "Member".into(),
                email: None,
                role: "member".into(),
                password_hash: "unused".into(),
                created_by: "admin".into(),
            })
            .await?;
        let admin = resolve_identity(&state, &admin_id.to_string())
            .await?
            .ok_or_else(|| anyhow::anyhow!("Bootstrap account did not resolve"))?;
        let member = resolve_identity(&state, &member.id.to_string())
            .await?
            .ok_or_else(|| anyhow::anyhow!("Member account did not resolve"))?;
        let rule = |source: &str| NewRule {
            source: source.into(),
            instance: None,
            topic: "object.created".into(),
            version: 1,
            condition: Some(Condition {
                pointer: "/status".into(),
                equals: json!("private-value"),
            }),
        };
        let create =
            |user, source| create_rule(State(state.clone()), CurrentUser(user), Json(rule(source)));
        assert!(matches!(
            create(member.clone(), "svod.catalog").await,
            Err(AppError::Forbidden)
        ));
        let (_, Json(admin_rule)) = create(admin.clone(), "svod.catalog").await?;
        let _ = create(admin.clone(), "svod.catalog").await?;
        assert!(matches!(
            create(admin.clone(), "svod.unknown").await,
            Err(AppError::BadRequest(_))
        ));
        {
            let mut conn = pool.get().await?;
            conn.batch_execute("INSERT INTO svod_rbac_roles VALUES ('subscriber');
                INSERT INTO svod_rbac_permissions VALUES ('subscriber', 'events.subscribe', 'svod.catalog');").await?;
            diesel::sql_query("INSERT INTO svod_rbac_user_roles VALUES ($1, 'subscriber')")
                .bind::<Text, _>(member.uid())
                .execute(&mut conn)
                .await?;
        }
        assert!(matches!(
            create(member.clone(), "auth").await,
            Err(AppError::Forbidden)
        ));
        let (_, Json(member_rule)) = create(member.clone(), "svod.catalog").await?;
        let Json(member_rules) =
            list_rules(State(state.clone()), CurrentUser(member.clone())).await?;
        assert_eq!(
            member_rules
                .into_iter()
                .map(|rule| rule.id)
                .collect::<Vec<_>>(),
            [member_rule.id]
        );
        delete_rule(
            State(state.clone()),
            CurrentUser(member.clone()),
            Path(admin_rule.id),
        )
        .await?;

        {
            let mut conn = pool.get().await?;
            conn.batch_execute(
                "UPDATE local_users SET username = 'renamed-member' WHERE username = 'member';",
            )
            .await?;
        }
        let module = EventNotifications;
        let mut event = Publication {
            source: "svod.catalog".into(),
            instance: Some(Uuid::new_v4()),
            topic: "object.created".into(),
            version: 1,
            payload: json!({"status": "private-value", "message": "untrusted-text"}),
            key: Some("private-key".into()),
            depth: 0,
        };
        assert!(module.targets(&state, &event).await?.is_empty());
        event.instance = None;
        let targets = module.targets(&state, &event).await?;
        assert_eq!(targets.len(), 3);
        let nonmatch = Publication {
            payload: json!({"status": "not-a-match"}),
            ..event.clone()
        };
        let rejected = Uuid::new_v4();
        for target in &targets {
            module.deliver(&state, rejected, &nonmatch, target).await?;
        }
        let publication = Uuid::new_v4();
        for target in &targets {
            module.deliver(&state, publication, &event, target).await?;
            module.deliver(&state, publication, &event, target).await?;
        }
        let repo = state.require::<dyn NotificationRepo>();
        let recipients = [(&admin, "admin"), (&member, "renamed-member")];
        let mut broadcasts = [live.try_recv()?, live.try_recv()?];
        broadcasts.sort_unstable_by(|a, b| a.audience_users.cmp(&b.audience_users));
        for ((user, login), notice) in recipients.into_iter().zip(broadcasts) {
            let rows = repo.list_notifications_for(user.uid(), login).await?;
            let [row] = rows.as_slice() else {
                anyhow::bail!(
                    "Expected one stored notification for {login}, got {}",
                    rows.len()
                );
            };
            assert_eq!(row.recipient, login);
            assert_eq!(row.code, "event-notification");
            assert_eq!(row.message, "Event object.created from svod.catalog (v1)");
            assert!(row.object_id.is_nil());
            assert!(row.anchor.is_none());

            assert_eq!(notice.kind, "notification");
            assert_eq!(notice.code, row.code);
            assert_eq!(notice.message, row.message);
            assert_eq!(notice.occurred_at, row.occurred_at);
            assert!(notice.object_id.is_nil());
            assert!(notice.version_id.is_none());
            assert!(notice.anchor.is_none());
            assert!(notice.actor.is_empty());
            assert!(notice.audience_roles.is_empty());
            assert_eq!(notice.audience_users, [login.to_owned()]);
            let origin = notice
                .origin
                .ok_or_else(|| anyhow::anyhow!("Missing event origin"))?;
            assert_eq!(origin.source, event.source);
            assert_eq!(origin.instance, event.instance);
            assert_eq!(origin.topic, event.topic);
            assert_eq!(origin.version, event.version);
            assert_eq!(origin.recipient_uid.as_deref(), Some(user.uid()));

            repo.clear_notifications_for(user.uid(), login).await?;
        }
        assert!(matches!(
            live.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        for target in &targets {
            module.deliver(&state, publication, &event, target).await?;
        }
        assert!(matches!(
            live.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        for (user, login) in recipients {
            assert!(
                repo.list_notifications_for(user.uid(), login)
                    .await?
                    .is_empty()
            );
        }

        // These targets were queued before deletion and RBAC revocation.
        delete_rule(
            State(state.clone()),
            CurrentUser(admin.clone()),
            Path(admin_rule.id),
        )
        .await?;
        {
            let mut conn = pool.get().await?;
            conn.batch_execute(
                "DELETE FROM svod_rbac_permissions;
                UPDATE local_users SET role = 'member' WHERE username = 'admin';",
            )
            .await?;
        }
        let publication = Uuid::new_v4();
        for target in &targets {
            module.deliver(&state, publication, &event, target).await?;
        }
        assert!(matches!(
            live.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        for (user, login) in recipients {
            assert!(
                repo.list_notifications_for(user.uid(), login)
                    .await?
                    .is_empty()
            );
        }
        Ok(())
    }
}
