# Alerts

A saved query can carry an alert: Logpond counts the query's matches over a recent window on a schedule, and tells you when the count goes above or below a threshold, and again when it goes back. Notifications go to a webhook or to a script you provide.

## Adding an alert

1. Run the search you want to watch on the Search page, for example `service:worker level:error`.
2. Click **Save query**, give it a name, and tick **Alert on this query**.
3. Pick the rule: **When count is** above or below a number, **in the last** window (1m to 24h in the dialog).
4. Pick where to send it: **Webhook** with a URL, or **Script** with the absolute path of an executable on the Logpond host.
5. Click **Send test** to check the delivery before saving. The result shows next to the button.
6. Click **Save**. The saved query and its alert are stored together; if the alert has a problem (for example, the script does not exist) nothing is saved and the dialog shows why.

The alert counts the saved query's search text over its own window, ending at the time of each check. The saved query's time range is only used when you open it from the **Saved** picker. Free text in it matches as in search, each word on its own; alerts saved before that change are listed in a startup warning (see [Troubleshooting](troubleshooting.md#saved-query-free-text-may-match-differently-since-this-upgrade-at-startup)).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/alert-dialog-dark.webp">
  <img alt="The Save query dialog with Alert on this query ticked, showing the comparator, threshold, window and webhook URL fields and the Send test button" src="images/alert-dialog-light.webp">
</picture>

## The Alerts page

The **Alerts** page (`/alerts`, linked from the masthead) lists every alert: the saved query (a link to its search over the alert's window), the rule, the state, the last check time and count, and where it sends. **Edit** opens the rule in place, where you can change it, turn it off or delete it; deleting an alert keeps the saved query. **Send test** sends a test for one alert, and **Send test to all** sends one to every enabled alert. When any enabled alert is triggered, the masthead's Alerts link shows how many, on every page. The old Admin Alerts tab address, `/admin/alerts`, redirects here.

With [sign-in](authentication.md) on, the list is grouped into **Yours**, **Others** (with "by <name>", or "by deleted user") and **Before sign-in** (alerts made while sign-in was off), and **All** / **Mine** at the top shows everyone's or only yours. Any signed-in user can create, edit, test and delete any alert, viewers included.

An alert can make Logpond `POST` to any URL or run any executable on the host, so anyone who can sign in can do that. Give accounts only to people you would trust with it.

Two shortcuts on the Search page: **More > Create alert** opens the Save query dialog with the alert section on, and the **Saved** picker shows a bell beside saved queries that have an alert.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/alerts-page-dark.webp">
  <img alt="The Alerts page listing alerts with their rule, state, last check and webhook target" src="images/alerts-page-light.webp">
</picture>

States:

| State | Meaning |
| --- | --- |
| OK | The last check did not meet the rule. |
| Triggered | The last check met the rule. |
| Error | The last check could not run, for example because the window is longer than `query.max_time_range`. The state is left as it was; hover for the error. |
| Off | The alert is turned off and not checked. |

## When notifications are sent

Every `alerts.check_interval` (one minute by default) Logpond checks each enabled alert:

- When an alert goes from OK to Triggered, it sends one **triggered** notification.
- While it stays Triggered, it sends nothing more.
- When it goes back to OK, it sends one **recovered** notification.

The state survives restarts, so restarting Logpond does not repeat a notification. If a notification cannot be delivered, Logpond tries again at the next check (not sooner) until it goes through or the alert recovers, so a receiver that is down for a while gets the current state once it is back.

Turning an alert off resets it to OK without a notification. Changing a rule keeps the current state, and the next check judges the new rule against it. Deleting a saved query deletes its alert.

Counts stop at 10,000 (or just above the threshold, when that is higher), the same cap as the live count on the Search page. Such counts are marked as "at least" in notifications and shown as `≥` on the Alerts page.

When the disk is nearly full and an open hour cannot be read, a check that would need it fails instead of counting without it, so the alert keeps its state and sends nothing until the hour can be read again (see [Troubleshooting](troubleshooting.md)). The same goes for a segment whose file searches cannot read (see [Damaged data](rehydration-and-import.md#damaged-data)): the alert keeps its state, with the segment and the reason as its error, until the file is repaired or the alert's time range has moved past it.

## Webhook notifications

Logpond sends a `POST` with `Content-Type: application/json` and this body:

```json
{
  "version": 1,
  "event": "triggered",
  "state": "triggered",
  "previous_state": "ok",
  "saved_query": { "id": "sq-9a01", "name": "Worker errors", "q": "service:worker level:error" },
  "rule": { "comparator": "above", "threshold": 50, "window": "5m" },
  "count": 73,
  "count_exact": true,
  "window_start": "2026-12-08T14:27:00Z",
  "window_end": "2026-12-08T14:32:00Z",
  "checked_at": "2026-12-08T14:32:00Z",
  "triggered_at": "2026-12-08T14:32:00Z",
  "link": "https://logs.example.com/?q=service%3Aworker+level%3Aerror&range=custom&from=2026-12-08T14%3A27%3A00Z&to=2026-12-08T14%3A32%3A00Z&sort=desc",
  "message": "Worker errors triggered: count 73 is above 50 in the last 5m"
}
```

`event` is `triggered`, `recovered` or `test`. `link` opens the search over the checked window; it is a full URL when `alerts.base_url` is set and a path otherwise. `triggered_at` is left out once the alert has recovered.

Any 2xx response counts as delivered. Each request times out after `alerts.webhook_timeout` (10s). A network error, a timeout, a 429 or a 5xx is retried twice, 1s and then 2s later; other responses, including redirects, are not retried. The URL must be `http` or `https`. Logs show only its scheme and host, since webhook URLs often carry a token in the path.

## Script notifications

A script is run the way the [archive script backend](archival.md#script-backend) runs its script:

```
<script> alert --event triggered --state triggered --saved-query-id sq-9a01 --count 73 --comparator above --threshold 50 --window 5m
```

The same values, and the rest of the webhook body, are in the environment:

| Variable | Value |
| --- | --- |
| `LOGPOND_MODE` | `alert` |
| `LOGPOND_INVOCATION_ID` | A unique ID for correlation in the logs |
| `LOGPOND_ALERT_EVENT` | `triggered`, `recovered` or `test` |
| `LOGPOND_ALERT_STATE`, `LOGPOND_ALERT_PREVIOUS_STATE` | `ok` or `triggered` |
| `LOGPOND_ALERT_SAVED_QUERY_ID`, `LOGPOND_ALERT_SAVED_QUERY_NAME`, `LOGPOND_ALERT_QUERY` | The saved query |
| `LOGPOND_ALERT_COMPARATOR`, `LOGPOND_ALERT_THRESHOLD`, `LOGPOND_ALERT_WINDOW` | The rule |
| `LOGPOND_ALERT_COUNT`, `LOGPOND_ALERT_COUNT_EXACT` | The count |
| `LOGPOND_ALERT_WINDOW_START`, `LOGPOND_ALERT_WINDOW_END`, `LOGPOND_ALERT_CHECKED_AT`, `LOGPOND_ALERT_TRIGGERED_AT` | RFC 3339 times |
| `LOGPOND_ALERT_LINK`, `LOGPOND_ALERT_MESSAGE` | As in the webhook body |

The webhook's JSON body is also written to the script's standard input, so a script can forward it as is:

```sh
#!/bin/sh
# Forward the notification to a chat webhook kept outside Logpond.
curl -fsS -X POST -H 'Content-Type: application/json' --data-binary @- "$CHAT_WEBHOOK_URL"
```

Exit code 0 means delivered; anything else is a failure, retried at the next check. Each run times out after `alerts.script_timeout` (30s): the script gets `SIGTERM`, then `SIGKILL` 5s later. Standard output and error go to Logpond's log, tagged with the invocation ID. One alert script runs at a time. As with archive scripts, `AWS_*` and `LOGPOND_*` variables from Logpond's own environment are not passed on; other variables, such as `PATH` and `CHAT_WEBHOOK_URL` above, are.

The path must be absolute and normalized, and point at an executable file when the alert is saved.

## Configuration

| Config key | Environment variable | Default |
| --- | --- | --- |
| `alerts.check_interval` | `LOGPOND_ALERTS_CHECK_INTERVAL` | `1m` |
| `alerts.max_concurrent_checks` | `LOGPOND_ALERTS_MAX_CONCURRENT_CHECKS` | `2` |
| `alerts.webhook_timeout` | `LOGPOND_ALERTS_WEBHOOK_TIMEOUT` | `10s` |
| `alerts.script_timeout` | `LOGPOND_ALERTS_SCRIPT_TIMEOUT` | `30s` |
| `alerts.base_url` | `LOGPOND_ALERTS_BASE_URL` | (unset) |

See [Configuration](configuration.md#alerts) for details. Each check is one count query, so `alerts.max_concurrent_checks` bounds how many run at once and keeps the checks inside the memory budget.

## API and metrics

Alerts can be read and set through `GET`, `PUT` and `DELETE /api/saved-queries/:id/alert`, listed with `GET /api/alerts`, and tested with `POST /api/alerts/test`; see the [API reference](api-reference.md#get-apisaved-queriesidalert). `/metrics` has `logpond_alert_checks_total{result}`, `logpond_alert_notifications_total{delivery,event,outcome}` and `logpond_alert_check_duration_seconds`; see [Metrics and Health](metrics-and-health.md).
