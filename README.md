# svod-plugin-event-notifications

Модуль сохраняет персональные правила подписки и доставляет уведомления в ящик пользователя. Тело события не попадает в текст уведомления или SSE. Хост с динамическими плагинами не обязателен: можно подписаться на события статических модулей.

## Подключение

Рядом нужны `svod-kernel`, `svod-plugin-auth`, `svod-plugin-rbac`, `svod-plugin-notifications`, для тестов также `svod-plugin-eventbus`. Добавьте в продукт `svod-plugin-jobs-pg` и `svod-plugin-eventbus`. Используйте одну копию ядра 0.4 с `EventRouter`. Разверните PostgreSQL, зарегистрируйте `JobsPgPlugin`, `EventBusPlugin::with_channel("product:events")`, `AuthPlugin::core()` со способами входа, `RbacPlugin::core()` и `NotificationsPlugin::core()`. Затем добавьте `Box::new(svod_plugin_event_notifications::EventNotifications)`.

Сохранены ID `event-notifications`, имя таблицы `asoc_event_notification_rules` и миграция. При переносе из ASOC замените локальный модуль этим крейтом. Не регистрируйте оба сразу.

## Проверка

1. Выдайте пользователю `events.subscribe` на источник. Во время доставки получатель по-прежнему должен иметь это право и активную учётную запись.
2. Создайте правило через `POST /api/v1/event-notifications/rules` с JSON `{"source":"svod.auth","topic":"user.created","version":1}`. На изменяющие запросы с сессией передавайте `X-CSRF-Token` из cookie `svod_csrf`.
3. Для динамического источника добавьте `instance` с UUID установки. Для отбора по значению добавьте `"condition":{"pointer":"/uid","equals":"user-1"}`. Новый экземпляр с тем же именем не наследует подписку.
4. Опубликуйте подходящее событие и прочитайте `GET /api/v1/notifications`. Повторная доставка и пересекающиеся правила не должны давать дубликат одному UID. `GET /api/v1/event-notifications/rules` перечисляет свои правила, `DELETE /api/v1/event-notifications/rules/{id}` удаляет правило.

Тесты: `cargo test --locked`. С отдельной тестовой PostgreSQL задайте `ASOC_TEST_DATABASE_URL` и запустите `cargo test --locked -- --include-ignored`.
