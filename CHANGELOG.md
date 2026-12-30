# Changelog

## 0.2.42 (unreleased)

Require Inkbox SDK 0.7.67 for consistent SMS consent errors and model selection.

## 0.2.41 (unreleased)

- Keep the original reply address for reminders scheduled from a direct email. Use the selected model for each hosted turn.
- Allow more time to load a conversation before sending a message to the agent.

## 0.2.40 (unreleased)

- Choose sender-only delivery for final email replies with `inkbox_reply_current`. The default remains reply-all.
- A direct reply to the current email counts as the final answer. Use a separate send for progress updates.
- Retry a corrected email after a confirmed rejection. An uncertain send still suppresses automatic follow-ups.

## 0.2.39 (unreleased)

- Use the shared SDK to validate conversation deliveries and prepare temporary context.
- If a conversation changes before a queued message can start, the message fails without sending a reply.
- Add support for scoped conversation turns in compatible hosted environments. Earlier messages are supplied separately from the live request. Isolated task replies stay on the incoming task.

## 0.2.38 (unreleased)

- Update the signed external event test to verify the structured turn summary. Webhook behavior is unchanged.

## 0.2.37 (unreleased)

- Log a structured `claude_webhook_turn` summary for inbound and external webhook turns. The summary replaces the reply preview and distinguishes text-only turns, explicit refusals, denied permissions, tool errors and confirmed tool results. Delivery and retry behavior are unchanged.

## 0.2.36 (unreleased)

- Add `INKBOX_INBOUND_TOOL_POLICY`. `ask` (the default) keeps sending permission requests to the sender. `auto` approves every tool on turns the gateway runs, including messages, calls, A2A tasks, and external or webhook events. Under `auto`, `AskUserQuestion` still goes to the sender when the turn has a conversation to reply in; otherwise it is declined at once with "No one is available to answer. Proceed with your best judgment." This lets external and webhook turns, which have no one to ask, run tools that need approval.
- Add `INKBOX_EXTRA_MCP_SERVERS`, a JSON object of MCP server configs added to gateway sessions next to the Inkbox tools. Header values are passed through unchanged. Their tools ask for permission under `ask` and run under `auto`. An invalid value, or a server named `inkbox`, stops the gateway at startup with a configuration error.
- Add `INKBOX_REMOTE_TOOLS_EXCLUDE`, a comma-separated list of remote Inkbox tool names to hide from Claude. Calls to them, including through a compatibility name or `inkbox_reply_current`, are refused.
- When Inkbox refuses a turn's model call for an account reason (`included_credits_unavailable`, `included_credits_exhausted`, `spending_limit_reached`, `model_capacity_reserved`, `customer_model_key_rejected` or `customer_credits_exhausted`), reply with the SDK's message for that reason instead of asking the sender to try again. Other refusals, such as rate limits and outages, still send the generic retry reply, and the provider's error text is never sent. A turn refused for one of these reasons is reported as `model_quota_exceeded`, or `model_auth_failed` for a rejected model key, even when the error carries no other recognizable code. A refused inbound A2A task fails with the same message; other refusals keep "The agent could not finish this task."
- Require Inkbox SDK 0.7.54.
- Fixed: inbound calls now honor `INKBOX_ALLOWED_USERS`. When an allowlist is set and `INKBOX_ALLOW_ALL_USERS` is off, a call from a number not on the list, or from an unknown number, is declined before the call connects, and an Inkbox-hosted call from such a number runs no after-call work. Calls the agent places, and setups with an empty allowlist or `INKBOX_ALLOW_ALL_USERS` on, are unchanged. Thanks to Jay Joshi for the report that led to this fix.

## 0.2.35 (unreleased)

- Handle `computer.created`, `computer.started`, `computer.stopped`, `computer.paused`, `computer.resumed`, `computer.failed`, and `computer.deleted` events, from a webhook subscription or as hosted deliveries. Each event runs a turn in one `computer:<computer_id>` session per computer, so repeat events for a computer share history and never enter a contact's session. The turn shows the event, computer id, state, failure category when present, and event time; its reply is not sent. A redelivered event runs once. A hosted delivery of one of these events is not reported complete when its turn raised an error or Claude ended it with an error result. Previously these events were ignored, or treated as external events when `INKBOX_EXTERNAL_EVENTS_ENABLED` was set.

## 0.2.34 (unreleased)

- Report why a managed delivery's Claude turn failed when the model provider refused it: `DeliveryWork.failure` is `model_quota_exceeded` for credit, billing or quota refusals (including `insufficient_quota`), `model_auth_failed` for authentication or permission errors, and `model_unavailable` for rate limits, overload, and server errors that remain after Claude Code's own retries. Such a turn has ended, so `DeliveryWork.uncertain` stays false; any other failure still leaves the outcome unknown. A normal turn that ends with one of these errors now resolves its delivery work as failed instead of completed.
- Require Inkbox SDK 0.7.44.

## 0.2.33 (unreleased)

- Fail an inbound A2A task with a short generic reason when its Claude turn ends in an error or raises, instead of completing it with the error text or leaving it working. A transient error while failing the task is retried, and a turn cut short by shutdown is left to run again on restart. A task the agent already completed, failed, or handed back to the caller is not changed, and neither is a task that was canceled.
- Explain how to provide `INKBOX_CLAUDE_VAULT_KEY` to an agent hosted by Inkbox: save it as a Secret in the identity's Env vars tab. Self-hosted setups still set it in the local environment.

## 0.2.32 (unreleased)

- Wait for incoming Slack voice-note transcripts the same way as other channels, including the completion notification, a single message read, and the transcript label.

## 0.2.31 (unreleased)

- Add `INKBOX_DELIVERY_MODE=local`: open no tunnel, register no webhook URL, listen on 127.0.0.1 only, and accept event bodies up to 2 MiB. Signature verification is unchanged.
- Handle `inbound.received` events in local delivery mode. Each event requires a valid Inkbox signature, is saved to a local queue before it is acknowledged, and resumes after a restart; repeats of a `delivery_id` are ignored and replays run again. `agent` sources run one turn in the `inbound:<source id>` session; `script` sources run the command with the event on stdin and pass up to 64 KiB of output to the agent, marked `(truncated)` when cut. The body (base64 decoded) or script output is written to `~/.inkbox/inbound/events/<delivery_id>/body` with a `request.json` of the method, query, headers and event metadata (0700 directory, 0600 files, removed after 7 days by a sweep at startup and hourly), so a replay never overwrites an earlier one. The agent's message gives the source, signature status, receive time, media type (parameters dropped), request body size and that directory, followed by the source's instructions and the content under an untrusted-data label: UTF-8 content up to 4 KiB is shown inline, and larger or binary content is only pointed at. If the files cannot be written, the message says so and carries the content inline, capped at 64 KiB. A script run cut off by a restart counts toward its 5 runs. Scripts run up to 5 times (retries after 10 s, 30 s, 2 min, and 10 min, 120 s timeout each). An agent turn runs at most once: a failed or interrupted turn is reported, never repeated, and a failed turn on script output does not run the script again. Agent turns are bounded at 30 minutes from when they start running; a turn past the bound is interrupted, and a turn that ends with an error result counts as failed. At most four scripts run at once. A new delivery gets a 503 while 100 events or 64 MiB of unfinished work are queued, so it is delivered again later. A failed script or agent turn is reported to Inkbox with the event's `delivery_id`; the report is retried with backoff (at most an hour apart) while the bridge runs and again on every start until it is recorded. A 2xx, a 409 (stale delivery) or any other 4xx except 408 and 429 ends the retries.
- `InkboxGateway.inbound_activity()` returns the number of inbound events still to handle, including running scripts and script retry waits; pending failure reports are not counted.
- `InkboxGateway.inbound_full()` tells a host that acknowledges deliveries itself to refuse a new `inbound.received` delivery first; such a host sets `inbound_bounded = False` so a delivery it already acknowledged is always queued.
- Require Inkbox SDK 0.7.41.

## 0.2.30 (unreleased)

- Wait up to 60 seconds for incoming voice-note transcripts, then read the message once before continuing with its original attachments.
- Register transcription-completion notifications automatically and label generated voice-note text distinctly from typed messages.
- Retain pending voice-note receipts and their original deadline across gateway restarts without waking twice for late completion notifications.

## 0.2.29

- Resolve pending consults when final reply delivery cannot be confirmed.

## 0.2.28

- Pin Claude Code 2.1.280 through Claude Agent SDK 0.2.158 for Claude Opus 5.5.

## 0.2.27

- Keep inbound delivery unresolved when a final reply cannot be confirmed.

## 0.2.26

### Changed
- Require Inkbox SDK 0.7.39 for durable messaging and remote tool handling.

## 0.2.25

### Fixed
- Install the plugin and its CLI when syncing the locked Python environment.

## 0.2.24

- Make managed diagnostics use a recent runtime health report instead of terminal signing-key or ordinary webhook settings. Keep standalone checks and report unavailable runtime evidence.

## 0.2.23

- Accept empty MCP continuation input requests through the pinned SDK revision.

- Keep contact and terminal-reply MCP arguments within the advertised schema while retaining durable operation identity and retry receipts.

## 0.2.22

- Advertise optional contact creation fields and string-only email and phone lists.
- Distinguish invalid tool arguments from authorization failures and report bounded schema details without argument values.

## 0.2.21

- Report bounded MCP failure stages and categories without logging request or response contents.
- Retry incomplete live-test call cleanup and verify calls have ended between tests.

## 0.2.20

- Deduplicate incoming message and call-completion retries by event ID even when each delivery has a new request ID.
- Ignore the standard Inkbox email footer when handling approval and cancellation replies.

## 0.2.19

- Keep remote tools with conditional input schemas visible in the native tool catalog while retaining full argument validation before execution.

## 0.2.18

- Reuse valid tunnel certificates across reconnects and renew mismatched or expired state with Inkbox SDK 0.7.38 or newer.
- Bound tunnel startup and reconcile cancelled attempts before reconnecting, including late listener cleanup.

## 0.2.17 (unreleased)

- Support existing inbound-admitted WhatsApp groups, conversation-isolated context, native mentions and readable mention names in groups and direct chats.
- Reuse native Claude session, permission and Companion checkpoints for group history, safe/relaxed attention, current grant validation and saved-answer recovery.
- Preserve group media, explicit quotes and reactions with actual-destination checks and idempotent send recovery. No group creation.
- Require published Inkbox SDK 0.7.29 or newer and verify its group contract.
- Show inline-reply author, text and attachment metadata in direct and group context, including quiet Companion history. Keep unavailable parents explicit without blocking current messages, and preserve per-conversation arrival order.

## 0.2.16

- Reuse identity-scoped WhatsApp webhook receivers on restart without replacing mixed-channel subscriptions.

- Keep overlapping WhatsApp send tools from replacing an unresolved request with a new send.
- WhatsApp direct messages only: reject recipient arrays and unsupported group events, including saved group routes.
- Explicit quoted replies and chronological thread reads.
- Named/custom versioned reactions, actor-scoped peer context, and silent self/delivery callbacks.
- Use plain replies by default; quote selectively with an explicit target, and preserve saved plain or quoted requests after uncertainty.
- Approved dedicated one-to-one WhatsApp: signed incoming messages, automatic replies,
  durable receipt/recovery state, owned attachments, and read-only availability.
- Add native WhatsApp tools, exact-route approvals/burst controls, temporary media
  renewal, and delivery notifications that never trigger a second agent reply.
- Require Inkbox SDK 0.7.26 or newer, below 1.0.0.
- Keep unfinished host work recoverable after explicit sends and retain distinct
  reaction updates and permission prompts.
- Reject unsupported saved WhatsApp routes and overlong replies without
  repeating them after a restart.

## 0.2.14

### Added

- Opt-in Slack tools and guided workspace/app installation, channel-wide Companion,
  exact-route controls, inline reactions and native threaded work status.
- Opt-in native iMessage source replies, durable ordinary-message receipts,
  compatible burst collection, queued follow-ups, and bounded thread reads.
- Identity-scoped Vault metadata, selected credentials and current 2FA codes with
  lazy local unlocking, fresh access checks and no TOTP seed exposure.
- Separate readiness diagnostics, native process ownership fencing, positive
  saved-answer recovery and retained unconfirmed outcomes without replay.

### Fixed

- Serialize permission prompts and treat fresh instructions as new work without
  consuming them as an obsolete permission answer. Preserve exact Slack actor
  and native-thread ownership for controls.
- Persist native Stop targets and unresolved process fences across repeated restarts;
  reject stale or ambiguous Slack connections before replies and status cleanup.
- Reconnect a stale Claude login once only before any execution, never replaying
  an auth failure after assistant/tool progress or saving an error response session ID.
- Quarantine vanished/reused native parent processes instead of treating an old
  descendant snapshot as proof that orphaned tools stopped.
- Drain native tool side effects during shutdown, preserve unrelated voice work
  when stopping native iMessage, and retain callback-first outbound failures.
- Automatically resume durable Slack and native iMessage work after temporary
  pre-submission or read-only delivery checks recover, preserving saved answers
  and working status without replaying an uncertain model task or send.
- Preserve exact positive shutdown fences across restart; keep cleanup running
  for other conversations when a host outcome remains unconfirmed.
- Recognize native Slack mentions in permission replies, retain bystander input
  quietly while approval is pending, and preserve unrelated queued consultations.
- Retain quiet iMessage failure notices durably without changing accepted sends
  into rejected tool results; independent explicit sends never inherit reply routing.
- Persist native iMessage reaction turns before processing, reply to the reacted-to
  message, and prevent duplicate work after restart.
- Preserve incompatible iMessage follow-ups across retries and retain native Slack
  Stop targets across restart without cancelling later work.
- Keep unconfirmed-outcome context after shutdown and route callback-first delivery
  notices to the accepted send's conversation once its destination is known.
- Reset execution proof when a retry acquires a new host, retain exact positive
  fence proof across transient journal failures, and keep uncertain saved-answer
  sends out of pre-submission retry and terminal-failure paths.


## 0.2.13

### Added

- Companion mode with complete paginated initialization history, isolated
  activation context, ordered durable receipts, and saved reply destinations.
- Safe and Relaxed Companion response modes, plus optional explicit-mention
  group replies. Quiet messages persist without starting a model turn; Companion
  email also accepts the agent's address in the current To list.
- Setup prompts for both response policies, preserving existing choices.
- Durable model-result checkpoints, bounded retries before submission or send,
  and paused recovery for uncertain external outcomes.

### Fixed

- Group SMS and iMessage reactions share the originating conversation rather
  than selecting a participant's direct session. Delivery recovery stays scoped.
- Group controls and approval answers use raw message text; unrelated senders
  and reactions cannot consume another participant's pending prompt.
- Queued turns, permission prompts, errors, and delivery recovery retain their
  original channel and destination. Automatic email replies preserve recipients
  and threading through the SDK reply-all operation.
- Mixed-case email authors work throughout initialization and approval handling.
- Failed permission prompts release pending answers, and email failure recovery
  preserves the original stored reply UUID. Corrupt checkpoints pause only their
  own scope; unsigned Companion envelopes never enter ordinary routing.
- Startup failures preserve selected sessions; closing during startup cannot
  resurrect a stale client. Early completed results retain their output.
- Partial contact edits no longer require email or phone identifier fields.

### Changed

- Requires published Inkbox SDK `>=0.7.6,<1.0.0`.
- Companion approvals bind to the asked sender; sponsor controls bind to the
  activation sponsor. Both use current-message admission and
  addressing gates. Ordinary group controls and asked-sender approvals remain
  mention-exempt.
- Live Companion turns reuse the saved signed route and sponsor reply anchor
  without repeated activation-history lookups.
