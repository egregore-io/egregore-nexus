Static candidates in production Gateway source, paths relative to `gateway/src/server/`. First matching line per file and role. DDL is CREATE TABLE. R covers FROM/JOIN, W covers INSERT/UPDATE/DELETE/REPLACE. `*` marks both processing table alternatives. M is migration SQL, T is trigger SQL. O marks Drizzle name matches on the separate ReadDb and does not establish Gateway store access. — means no match. Uppercase SQL and direct Drizzle calls only. Reads implicit in upserts and constraints, other computed SQL, indirect calls, aliases and runtime reachability require review.

| Table | Plan target | DDL | R | W | Other roles |
|---|---|---|---|---|---|
| `access_audit` | gateway/14d | `store/migrations.ts:753` | `devices/store.ts:3239` | `devices/store.ts:742` | — |
| `agent_metadata` | identities | `store/migrations.ts:614` | `mcp/acl.ts:697` `projection/reconcileMembers.ts:119` `read/canonical.ts:745` | `projection/apply.ts:375` `read/canonical.ts:709` | — |
| `bus_messages` | core | `store/migrations.ts:388` | `agui/gatewayDeveloperEvents.ts:243` `api/agentActivityHistory.ts:100` `api/handlers.ts:900` `hooks/afterReceipt.ts:483` `im/outboundRouting.ts:30` `messagePost/readView.ts:273` `peer/busBridge.ts:1721` `peer/deliveryFailure.ts:69` `projection/apply.ts:823` `read/canonical.ts:657` `read/notificationsFeed.ts:534` `store/repos/messages.ts:270` `transport/host.ts:1238` | `hooks/afterReceipt.ts:491` `peer/store.ts:2131` `projection/apply.ts:432` `store/repos/messages.ts:232` | — |
| `credentials` | auth-review | `identity/credentials.ts:38` | `acp/contextOwner.ts:62` `conversation/store.ts:149` `identity/bearer.ts:253` `identity/credentials.ts:150` `identity/script.ts:104` | `conversation/store.ts:127` `identity/bearer.ts:273` `identity/credentials.ts:109` `identity/script.ts:82` | — |
| `delivery_outcomes` | core | `store/migrations.ts:408` | `peer/deliveryFailure.ts:108` `projection/apply.ts:1020` `read/canonical.ts:1455` `read/notificationsFeed.ts:457` | `projection/apply.ts:830` | — |
| `device_challenges` | device-review | `store/migrations.ts:729` | `devices/store.ts:2282` | `devices/store.ts:2206` | — |
| `device_enrollments` | device-review | `store/migrations.ts:706` | `devices/store.ts:903` | `devices/store.ts:798` | — |
| `device_grants` | device-review | `store/migrations.ts:722` | `devices/store.ts:328` | `devices/replication.ts:197` `devices/store.ts:1161` | — |
| `device_sessions` | device-review | `store/migrations.ts:739` | `devices/store.ts:2876` `identity/credentials.ts:339` | `devices/replication.ts:279` `devices/store.ts:461` | — |
| `durable_events` | retire-review | `store/migrations.ts:568` | `projection/apply.ts:250` `projection/service.ts:1393` `store/repos/durableEvents.ts:135` | `store/repos/durableEvents.ts:169` | MR `store/migrations.ts:2160` |
| `durable_events_stats` | retire-review | `store/migrations.ts:585` | `store/repos/durableEvents.ts:132` | — | MR `store/migrations.ts:2143` MW `store/migrations.ts:2159` TW `store/migrations.ts:596` |
| `durable_queue_meta` | retire-review | `store/migrations.ts:561` | `projection/service.ts:1394` `store/repos/durableEvents.ts:116` | `store/repos/durableEvents.ts:361` | MR `store/migrations.ts:2142` MW `store/migrations.ts:2151` |
| `gateway_ingress` | gateway/14d | `store/migrations.ts:328` | `store/repos/ingress.ts:80` | `store/repos/ingress.ts:28` | — |
| `gateway_schema_migrations` | gateway/keep | `store/migrations.ts:1082` | — | — | MR `store/migrations.ts:1163` MW `store/migrations.ts:1109` |
| `hook_handler_executions` | gateway/14d | `store/migrations.ts:912` | `hooks/store.ts:219` | `hooks/store.ts:146` | — |
| `hook_pipeline_evaluations` | gateway/14d | `store/migrations.ts:899` | `hooks/store.ts:81` | `hooks/store.ts:64` | — |
| `hook_receipt_completion` | gateway/14d | `store/migrations.ts:926` | `hooks/store.ts:252` | `hooks/afterReceipt.ts:495` `hooks/store.ts:239` | — |
| `hook_verdicts` | gateway/14d | `store/migrations.ts:232` | `store/repos/hookVerdicts.ts:362` | `store/repos/hookVerdicts.ts:326` | — |
| `hotcache_cursors` | stream/24h | `store/migrations.ts:252` | `store/repos/hotCacheCursors.ts:58` | `store/repos/hotCacheCursors.ts:95` | — |
| `hotcache_gaps` | retire-review | `store/migrations.ts:259` | `store/repos/hotCacheCursors.ts:130` | `store/repos/hotCacheCursors.ts:115` | — |
| `human_session` | gateway/keep | `store/migrations.ts:438` | `acp/contextOwner.ts:63` `identity/credentials.ts:347` `identity/human.ts:422` | `conversation/store.ts:148` `identity/credentials.ts:370` `identity/human.ts:357` | MW `store/migrations.ts:1312` |
| `human_user` | gateway/keep | `store/migrations.ts:428` | `acp/contextOwner.ts:64` `command/sessionQueue.ts:259` `identity/human.ts:209` | `identity/human.ts:318` | MR `store/migrations.ts:1308` MW `store/migrations.ts:1303` |
| `identities` | identities | `store/migrations.ts:338` | `acp/authority.ts:82` `api/agentActivityHistory.ts:60` `api/handlers.ts:286` `command/sessionQueue.ts:329` `hooks/service.ts:380` `httpApi/agui.observe.ts:557` `httpApi/conversation.interrupt.ts:170` `httpApi/v1/$.ts:885` `mcp/acl.ts:697` `peer/busBridge.ts:2889` `peer/manager.ts:4926` `projection/reconcileMembers.ts:105` `projection/service.ts:1147` `read/canonical.ts:205` `read/notificationsFeed.ts:128` | `projection/apply.ts:387` `store/repos/routing.ts:23` | — |
| `im_accounts` | gateway/keep | `store/migrations.ts:1557` | `im/accounts.ts:68` `im/mentions.ts:22` | `im/accounts.ts:63` | — |
| `im_identity_links` | gateway/keep | `store/migrations.ts:1587` | `im/identityLinks.ts:48` `im/mentions.ts:37` | `im/identityLinks.ts:32` | — |
| `im_policy` | gateway/keep | `store/migrations.ts:1595` | `im/policy.ts:55` | `im/policy.ts:46` | — |
| `im_rooms` | gateway/keep | `store/migrations.ts:1577` | `im/mirror.ts:51` `im/rooms.ts:108` | `im/rooms.ts:63` | — |
| `logs` | logs | `store/migrations.ts:465` | `conversation/store.ts:170` | `conversation/store.ts:77` `im/db.ts:31` `transport/host.ts:1058` `transport/outbox.ts:85` | — |
| `mcp_access_denials` | ACL | `store/migrations.ts:643` | `mcp/acl.ts:664` | `mcp/acl.ts:657` | — |
| `mcp_acl` | ACL | `store/migrations.ts:628` | `mcp/acl.ts:579` | `mcp/acl.ts:616` | — |
| `mcp_acl_audit` | ACL | `store/migrations.ts:635` | `mcp/acl.ts:640` | `mcp/acl.ts:610` `projection/apply.ts:556` | — |
| `notification_reads` | gateway/14d | `read/notificationsFeed.ts:645` `store/migrations.ts:2556` | `read/notificationsFeed.ts:630` | `read/notificationsFeed.ts:431` | — |
| `notifications` | gateway/14d | `store/migrations.ts:419` | `projection/apply.ts:1004` `read/canonical.ts:1454` `read/notificationsFeed.ts:456` `store/repos/notifications.ts:39` | `projection/apply.ts:864` `store/repos/notifications.ts:18` | OR `read/queries.ts:1131` |
| `owner_devices` | device-review | `store/migrations.ts:684` | `devices/store.ts:319` | `devices/replication.ts:169` `devices/store.ts:355` | — |
| `peer_delivery_failures` | gateway/14d | `store/migrations.ts:172` | `peer/deliveryFailure.ts:86` | `peer/deliveryFailure.ts:90` | — |
| `peer_dm_deliveries` | gateway/14d | `store/migrations.ts:132` | `peer/deliveryFailure.ts:213` `peer/store.ts:2000` | `peer/deliveryFailure.ts:297` `peer/store.ts:1116` | — |
| `peer_dm_outbox` | gateway/14d | `store/migrations.ts:152` | `peer/store.ts:437` | `peer/store.ts:1121` | — |
| `peer_grants` | gateway/keep | `store/migrations.ts:182` | `peer/store.ts:2605` | `peer/store.ts:1104` | — |
| `peer_invites` | gateway/keep | `store/migrations.ts:192` | `peer/store.ts:1253` | `peer/store.ts:789` | — |
| `peer_links` | gateway/keep | `store/migrations.ts:57` | `peer/store.ts:351` | `peer/store.ts:621` | MW `store/migrations.ts:2375` |
| `peer_relay_members` | gateway/keep | `store/migrations.ts:206` | `peer/store.ts:3512` | `peer/store.ts:3497` | — |
| `peer_relay_nodes` | gateway/keep | `store/migrations.ts:220` | `peer/store.ts:3307` | `peer/store.ts:3315` | — |
| `peer_relay_state` | gateway/keep | `store/migrations.ts:213` | `peer/store.ts:3161` | `peer/store.ts:3168` | — |
| `peer_remote_agents` | gateway/keep | `store/migrations.ts:89` | `peer/store.ts:436` | `peer/store.ts:1100` | — |
| `peer_retired_labels` | gateway/keep | `store/migrations.ts:83` | `peer/store.ts:357` | `peer/store.ts:613` | — |
| `peer_shared_threads` | gateway/keep | `store/migrations.ts:113` | `peer/store.ts:1698` | `peer/store.ts:1108` | — |
| `peer_thread_deliveries` | gateway/14d | `store/migrations.ts:122` | `peer/store.ts:1908` | `peer/store.ts:1112` | — |
| `principal_aliases` | gateway/keep | `store/migrations.ts:984` | `acp/contextOwner.ts:66` `im/identityLinks.ts:112` `im/mentions.ts:35` `store/repos/principals.ts:56` | `store/repos/principals.ts:82` | MW `store/migrations.ts:1309` |
| `principals` | gateway/keep | `store/migrations.ts:978` | `acp/contextOwner.ts:65` `im/identityLinks.ts:27` `store/repos/principals.ts:44` | `im/identityLinks.ts:88` `store/repos/principals.ts:76` `transport/host.ts:1136` | MW `store/migrations.ts:1306` |
| `processing_handoffs` | retire-review | `store/migrations.ts:282` | `hooks/processingStore.ts:135` `hooks/processingStore.ts:142*` | `hooks/processingStore.ts:173*` `hooks/processingStore.ts:260` | — |
| `processing_jobs` | retire-review | `store/migrations.ts:273` | `hooks/processingStore.ts:130` `hooks/processingStore.ts:142*` | `hooks/processingStore.ts:173*` `hooks/processingStore.ts:245` | — |
| `projection_after_commit_obligations` | retire-review | `store/migrations.ts:506` | `store/repos/afterCommitObligations.ts:81` `store/repos/durableEvents.ts:322` `store/repos/events.ts:378` | `store/repos/afterCommitObligations.ts:57` | — |
| `projection_cursors` | stream/24h | `store/migrations.ts:314` | `projection/apply.ts:154` `store/repos/events.ts:74` | `store/repos/events.ts:249` | MR `store/migrations.ts:2020` |
| `projection_epoch_watermarks` | retire-review | `store/migrations.ts:524` | `store/repos/events.ts:55` | `store/repos/events.ts:223` | MR `store/migrations.ts:2004` MW `store/migrations.ts:2014` |
| `projection_events` | retire-review | `store/migrations.ts:304` | `store/repos/events.ts:99` | `store/repos/events.ts:196` | MR `store/migrations.ts:2009` |
| `projection_events_stats` | retire-review | `store/migrations.ts:535` | `store/repos/events.ts:296` | — | MR `store/migrations.ts:2056` MW `store/migrations.ts:2067` TW `store/migrations.ts:545` |
| `projection_gaps` | retire-review | `store/migrations.ts:320` | — | `projection/consumer.ts:611` `store/repos/events.ts:591` | — |
| `projection_quarantine` | retire-review | `store/migrations.ts:495` | — | `projection/consumer.ts:779` | — |
| `remote_access_policy` | device-review | `store/migrations.ts:766` | `devices/store.ts:289` | `devices/store.ts:308` | MW `store/migrations.ts:2488` |
| `remote_tunnel_nodes` | gateway/keep | `store/migrations.ts:2522` | `remote/tunnelRelay.ts:891` | `remote/tunnelRelay.ts:899` | — |
| `rendered_conversations` | retire-review | `store/migrations.ts:475` | — | `conversation/store.ts:196` | — |
| `rendered_messages` | retire-review | `store/migrations.ts:481` | `conversation/store.ts:255` | `conversation/store.ts:215` | — |
| `rest_bearer_token` | gateway/keep | `store/migrations.ts:446` | `identity/credentials.ts:309` | `identity/credentials.ts:329` | — |
| `runtime_descriptors` | identities | `store/migrations.ts:347` | `accounts/loginManager.ts:372` `acp/authority.ts:82` `api/handlers.ts:322` `hooks/service.ts:386` `peer/manager.ts:4927` `projection/apply.ts:569` `projection/service.ts:1184` `read/canonical.ts:206` `read/notificationsFeed.ts:232` `recording/service.ts:114` | `projection/apply.ts:110` `projection/consumer.ts:619` | MR `store/migrations.ts:1356` |
| `subject_bindings` | identities | `store/migrations.ts:989` | `store/repos/principals.ts:151` | `store/repos/principals.ts:128` `transport/host.ts:1142` | — |
| `thread_members` | core | `store/migrations.ts:367` | `projection/service.ts:1145` `read/canonical.ts:623` `store/repos/routing.ts:83` | `projection/apply.ts:379` `store/repos/routing.ts:72` | OR `read/queries.ts:630` |
| `threads` | core | `store/migrations.ts:360` | `api/handlers.ts:304` `httpApi/agui.observe.ts:575` `peer/busBridge.ts:3019` `peer/store.ts:1850` `projection/service.ts:1146` `read/canonical.ts:622` `read/metadata.ts:81` `read/notificationsFeed.ts:150` `transport/outbox.ts:274` | `peer/busBridge.ts:2931` `projection/apply.ts:697` `store/repos/routing.ts:47` | OR `read/queries.ts:288` |
| `topic_subscriptions` | core | `store/migrations.ts:379` | `read/canonical.ts:585` | `projection/apply.ts:383` | — |
| `topics` | core | `store/migrations.ts:374` | `read/canonical.ts:1419` | `projection/apply.ts:732` | OR `read/queries.ts:1067` |
| `transport_ingress` | gateway/14d | `store/migrations.ts:1015` | — | `im/ingressWindow.ts:12` `transport/host.ts:827` | — |
| `transport_lane_bindings` | gateway/keep | `store/migrations.ts:997` | `im/rooms.ts:77` `store/repos/lane-bindings.ts:55` `transport/outbox.ts:73` | `im/rooms.ts:70` `store/repos/lane-bindings.ts:35` | MR `store/migrations.ts:1627` MW `store/migrations.ts:1621` |
| `transport_outbox` | gateway/14d | `store/migrations.ts:1021` | `im/inbound.ts:26` `transport/outbox.ts:188` | `im/mirror.ts:36` `transport/outbox.ts:138` | MR `store/migrations.ts:1743` |
| `transport_secrets` | gateway/keep | `store/migrations.ts:1007` | `transport/secrets.ts:41` | `transport/secrets.ts:17` | — |
