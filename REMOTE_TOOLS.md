# Remote Inkbox tools

Claimed identity credentials discover tools from the current Inkbox MCP catalog.
The complete input/output schemas, annotations and structured results travel with
the catalog. New remote tools do not require a plugin release. Calls use the
native session, turn and call identity, retain a durable continuation before
execution, and recheck current authorization when retrying. An expired uncertain
operation is not converted into a new send.

To hide specific remote tools, set `INKBOX_REMOTE_TOOLS_EXCLUDE` to a comma-separated
list of their names. They are left out of the catalog Claude sees, and calls to them,
including through a compatibility name or `inkbox_reply_current`, are refused.

Admin and unclaimed credentials retain their supported local setup and tools.
An unknown credential type or failed authority check cannot authorize remote tools.
Existing configuration, unrelated tool connections and conversation history remain
in place.

## Capability ownership

| Capability | Owner and preserved behavior |
| --- | --- |
| Current catalog, including mail, conversations, contacts, notes, calls and available channel operations | Remote MCP; full schema validation and current identity authority. |
| Legacy contact lookup/list/get/create/update/delete names | Compatibility names delegated to the matching remote tool, including labeled addresses and stable mutation identity. |
| Channel send/reply helpers | Local delivery plumbing retains local-file staging, channel formatting, native source checks and delivery receipts. Canonical remote sends remain available for ordinary tool use. |
| Historical list/read helpers without an equivalent schema | Retained for their existing date filters, raw message access, conversation selectors or transcript behavior. They do not define the remote catalog. |
| Voice sessions and live-call controls | Local transport and host callbacks remain responsible for voice connections and native execution. |
| A2A callbacks and delegation | Local task context, progress, cancellation and caller routing remain responsible for delivery. Remote catalog tools are also available where supported. |
| Local secrets, local scheduling and media | Existing host/plugin implementations remain local. Remote discovery never moves local keys or files to a model-visible catalog. |

`inkbox_reply_current` declares a terminal text reply to the admitted email or SMS
message. Its destination comes from the original message; it accepts no destination
argument. Accepted or submitted-but-unconfirmed replies suppress the automatic
final text for that source. A direct `inkbox_email_reply` to the current message also suppresses
the automatic reply when accepted or when its confirmation is lost after submission. Use ordinary sends for progress and unrelated messages. An
uncertain helper call must be reconciled with the same text and operation; a
pre-execution rejection still allows a later reply. Other channel-specific reply
helpers retain their existing receipts and delivery behavior.

Call histories live under the plugin's private state directory, scoped to origin,
identity and session. Each session has a bounded history. Retire its history only
when the native session and any outstanding delivery have been retired; deleting
history for an active session discards retry identity.

## Claude Code behavior

Each native session uses an authenticated loopback MCP connection so native call
identity and structured results survive the transport. Discovery refreshes at the
next idle turn after five minutes; the native conversation remains the same.
Remote calls follow native permission decisions. The connection closes with its
owner, and calls from retired turns cannot execute. Detached inbound work stays
associated with its accepted delivery through completion or cancellation.

### Choosing an email audience

For a final email answer, use `inkbox_reply_current` with
`{"text":"Thanks","audience":"sender"}` to use only the sender's reply address (including Reply-To).
Omitting `audience` or choosing `"all"` keeps reply-all. Reuse the same text
and audience on retry. Do not follow a final send with a separate confirmation.

If a reply is explicitly rejected for a recipient mismatch, correct the recipients
and retry. A rejected sender-only reply never becomes an automatic group reply.
If delivery is uncertain, check the sent messages before taking further action.
Retry state can expire. Never start a new send to resolve an unknown outcome. An earlier accepted reply never sends a second body.
