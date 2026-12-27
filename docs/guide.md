# Personal event subscription guide

[Back to README](../README.md)

## Setup in a product

This is an embedded Rust module, not a separate service. It requires PostgreSQL-backed host storage and the following runtime providers:

| Module | Role |
| --- | --- |
| [svod-plugin-jobs-pg](https://github.com/svod-platform/svod-plugin-jobs-pg) | Run outbox delivery tasks. |
| [svod-plugin-eventbus](https://github.com/svod-platform/svod-plugin-eventbus) | Discover event contracts, persist publications and route deliveries. |
| [svod-plugin-settings](https://github.com/svod-platform/svod-plugin-settings) | Settings repository required by the authentication core. |
| [svod-plugin-auth](https://github.com/svod-platform/svod-plugin-auth) | Resolve signed-in users, active accounts and sessions; product chooses login providers. |
| [svod-plugin-rbac](https://github.com/svod-platform/svod-plugin-rbac) | Check resource-specific event permissions. |
| [svod-plugin-notifications](https://github.com/svod-platform/svod-plugin-notifications) | Store notifications and select optional delivery channels. |

Add the crates as Cargo dependencies in the product. Register these public plugins as part of the existing product composition:

```rust
use svod_kernel::plugin::PluginRegistry;
use svod_plugin_auth::AuthPlugin;
use svod_plugin_event_notifications::EventNotifications;
use svod_plugin_eventbus::EventBusPlugin;
use svod_plugin_jobs_pg::JobsPgPlugin;
use svod_plugin_notifications::NotificationsPlugin;
use svod_plugin_rbac::RbacPlugin;
use svod_plugin_settings::SettingsPlugin;

fn register_event_notifications(registry: &mut PluginRegistry) {
    registry.register(Box::new(SettingsPlugin::core()));
    registry.register(Box::new(AuthPlugin::core()));
    registry.register(Box::new(RbacPlugin::core()));
    registry.register(Box::new(JobsPgPlugin));
    registry.register(Box::new(EventBusPlugin::with_channel("example:events")));
    registry.register(Box::new(NotificationsPlugin::core()));
    registry.register(Box::new(EventNotifications));
}
```

Register each plugin once, and configure the product's authentication methods separately if not already present. The host supplies the role model, static permissions, session handling and storage. Set the host's `DATABASE_URL` from your deployment secrets, run the migrations and start workers. This plugin adds no environment variables of its own.

The plugin is enabled by default when included in the product. Do not register it together with a legacy local implementation of the same ID. The migrations retain existing subscription data: `0001_rules` creates the rules table; `0002_svod_names` renames it to `svod_event_notification_rules` alongside its indexes.

## Create and manage a rule

Grant an active local user `events.subscribe` on the event's **source resource** in RBAC. Event contracts must already be declared in the Event Bus; use the product's contract discovery or publisher documentation to select an exact source, topic and version.

For example, the authentication core declares `svod.auth` / `user.created` version 1. Create a subscription with an authenticated API credential accepted by the host:

```sh
curl -X POST "${BASE_URL}/api/v1/event-notifications/rules" \
  -H "Authorization: Bearer ${API_TOKEN}" \
  -H 'Content-Type: application/json' \
  -d '{"source":"svod.auth","topic":"user.created","version":1}'
```

With a session cookie instead, send the session cookie and the configured CSRF header for modifying requests (by default `X-CSRF-Token` with the value from the `svod_csrf` cookie).

A successful creation returns HTTP 201 and a rule of this shape:

```json
{
  "id": "00000000-0000-4000-8000-000000000001",
  "source": "svod.auth",
  "instance": null,
  "topic": "user.created",
  "version": 1,
  "condition": null
}
```

The ID above is illustrative; use the actual returned UUID. For a dynamic module, add `"instance": "<installation UUID>"`. The UUID matters: replacing an installation with another of the same source name does not transfer the subscription.

List or remove rules:

```sh
curl "${BASE_URL}/api/v1/event-notifications/rules" \
  -H "Authorization: Bearer ${API_TOKEN}"
curl -X DELETE "${BASE_URL}/api/v1/event-notifications/rules/${RULE_ID}" \
  -H "Authorization: Bearer ${API_TOKEN}"
```

Deletion returns HTTP 204 even when the rule is absent or belongs to someone else; the other user's rule is not modified. The API does not expose the owner UID or other users' rules. The read and delete paths require an active local account. Revocation of subscription permission stops future delivery even if an old rule still appears in the list.

## Conditions and limits

A rule can include:

```json
{
  "source": "svod.auth",
  "topic": "user.created",
  "version": 1,
  "condition": {
    "pointer": "/uid",
    "equals": "00000000-0000-4000-8000-000000000002"
  }
}
```

Use JSON Pointer (RFC 6901): `/a~1b` addresses a member named `a/b`; `~0` escapes a tilde. An empty pointer compares the whole payload. Comparison uses exact JSON equality, not string conversion. A missing path does not match JSON null. Omit the condition or set it to null for an unfiltered rule.

Validation rejects unknown JSON fields. Source/topic names use ASCII letters, numbers, `_`, `-`, and `.` with a maximum length of 128 bytes. The event identity, including version and instance, must match a declared contract. The pointer is limited to 256 bytes and 16 segments; the serialized equality value may be at most 2048 bytes. The route body limit is 16 KiB.

## Delivery lifecycle

1. Event Bus selects candidate rule IDs by event identity without evaluating payload conditions on the publisher path.
2. The outbox worker loads each still-existing rule and resolves the owner's current account and role.
3. It rechecks `events.subscribe`, then evaluates the rule condition against the event body. Deleted rules, inactive users, revoked access, or nonmatching conditions produce no notification.
4. `NotificationRepo::insert_once` atomically records the notification and delivery key (publication UUID, stable recipient UID). Repeated delivery and overlapping rules cannot create another inbox row for that pair.
5. For a newly inserted notification, the configured delivery channels receive the resolved login and the generic message (e.g. `Event user.created from svod.auth (v1)`); Event Bus emits an explicitly addressed live notification. The private payload and deduplication key are not included. External channel delivery is separate from atomic inbox insertion and should not be treated as exactly once.

The rule stores a condition; use nonsensitive values when possible and protect this table as private application data. Retrying, clearing the inbox, changing a login and removing an account have distinct semantics: the durable delivery key intentionally survives inbox clearing, while future deliveries use the current identity.

## Verify and develop

After composing the host, create a rule, generate a matching event through the product, and retrieve `GET /api/v1/notifications` as that user. Check that the same event does not create duplicates; repeat with a user denied access and a nonmatching condition. If using SSE, the `notification` signal includes source metadata but no raw publication body.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked

# Optional PostgreSQL integration test: never point this at a production database.
unset REDIS_URL REDIS_URL_FILE REDIS_SENTINEL_URLS REDIS_SENTINEL_URLS_FILE
export SVOD_TEST_DATABASE_URL='postgresql://localhost/svod_test'
cargo test --locked -- --include-ignored
```

The ignored integration test exercises current-account and scope checks, durable deduplication and private addressed notifications using isolated temporary tables. Pointer validation and equality are covered by unit tests.

Read the [implementation and tests](../src/lib.rs) for the plugin manifest, OpenAPI declarations and routing details.
