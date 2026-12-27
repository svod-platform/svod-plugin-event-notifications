# svod-plugin-event-notifications

The module stores personal subscription rules and delivers notifications to the user's inbox. Event bodies are not included in notification text or SSE. A host with dynamic plugins is not required: you can subscribe to events from static modules.

## Setup

You need `svod-kernel`, `svod-plugin-auth`, `svod-plugin-rbac`, and `svod-plugin-notifications`; tests also require `svod-plugin-eventbus`. Add `svod-plugin-jobs-pg` and `svod-plugin-eventbus` to the application. Use a single copy of kernel 0.4 with `EventRouter`. Deploy PostgreSQL and register `JobsPgPlugin`, `EventBusPlugin::with_channel("product:events")`, `AuthPlugin::core()` with login methods, `RbacPlugin::core()`, and `NotificationsPlugin::core()`. Then add `Box::new(svod_plugin_event_notifications::EventNotifications)`.

The `event-notifications` plugin ID, database table and migration stay the same. Replace the previous local implementation with this crate. Do not register both.

## Verification

1. Grant the user `events.subscribe` on the source. At delivery time, the recipient must still have this permission and an active account.
2. Create a rule with `POST /api/v1/event-notifications/rules` and JSON `{"source":"svod.auth","topic":"user.created","version":1}`. For session-based modifying requests, send `X-CSRF-Token` from the `svod_csrf` cookie.
3. For a dynamic source, add `instance` with the installation UUID. To filter by value, add `"condition":{"pointer":"/uid","equals":"user-1"}`. A new instance with the same name does not inherit the subscription.
4. Publish a matching event and read `GET /api/v1/notifications`. Redelivery and overlapping rules must not produce duplicates for one UID. `GET /api/v1/event-notifications/rules` lists the user's rules; `DELETE /api/v1/event-notifications/rules/{id}` deletes a rule.

Tests: `cargo test --locked`. With a separate test PostgreSQL, set `SVOD_TEST_DATABASE_URL` and run `cargo test --locked -- --include-ignored`.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
