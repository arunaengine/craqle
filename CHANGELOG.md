<!-- Records released behavior and upgrade requirements. -->
<!-- Copyright (c) 2026 ArunaStorage Team @ JLU Giessen -->
<!-- SPDX-License-Identifier: MIT -->

# Changelog

All notable changes to Craqle are documented here.

## 0.3.2 - Unreleased

### Added

- `CraqleNode::set_policy_with` takes a `PolicyWrite` with an explicit durability.
  `WalAlreadyDurable` sets the policy locally without publishing it or creating the graph topic.
- `CraqleNode::applied_cursor_digest` returns the digest `repair_irokle_topic_cursor` expects,
  so a fenced topic can be repaired on a running node.
- Full-text search also matches indexed words that start with a query word of at least three
  characters, so `SAMD` finds `SAMD00012345`. Exact word matches rank above such prefix matches.
  A very broad prefix keeps the prefix matches that fit the query budget instead of failing.
- `CraqleNode::store_database` returns the graph store's `commonstorage::Database` for live
  backups.
- `CraqleOptions::with_database` chooses the database of the graph store. The feature `sqlite`
  adds SQLite. The default stays the same and existing stores open unchanged.
- `CraqleNode::open_shared` opens a node in a database that its owner opened and uses for other
  rows too. A prefix keeps the keyspaces apart, and the search index has a folder of its own.
- `CraqleNode::begin_change` starts a `StagedChange`. Its documents, policies and deletions are
  staged in a transaction that the caller owns and commits with rows of its own. The caller then
  publishes the change. See "Changes in a transaction of the caller" in the crate documentation.
- `stored_graph_clock` reads the clock of a graph from a database of format `1.0` or `1.1` without
  opening the store as a node, so that nothing is written or converted.
- `ChangeWriter::export_rocrate`, `export_summary`, `graph_state` and `graph_snapshot` read a graph
  as the change leaves it, so that rows made from the new graph can be part of the same commit.
- `CraqleNode::wait_query_index` waits until the query index covers every finished commit, and
  `CraqleNode::query_index_position` tells how far it is.
- `CraqleNode::merge_batch_with` takes a `BatchWrite` that stores the graph policy in the same
  commit as the merged content and lets the caller choose the durability.
- `CraqleNode::plan_remove_data` plans removing one root-linked `File` entity (also typed
  `MediaObject`): the triples it holds and the root's `hasPart` link to it, without side
  effects. Other subjects stay, also their references to it; other entities are refused.
- `check_encoded` refuses an encoded term that no merge accepts, for callers that store the batch
  of another node before they merge it.
- `dropped_values` names what an import of a JSON-LD document leaves out without an error: property
  names that no context defines, and types, language tags and property addresses that are not valid.

### Changed

- Integrates Irokle 0.3.2 at revision `8f3259b05c4f2bd621aa1a815076065e4ab399ba`.
- `CraqlePersistMode` replaces `CraqleFjallPersistMode`, and `CraqleNode::persist_store` replaces
  `persist_fjall`. The old names still work and are deprecated.
- Uses ro-crate-rs at revision `9cbb366c7569e79220a2c047a54309d596f8d208`, which moves to zip 9.
- Updates tantivy to 0.27, rustls to 0.23.46, and the Oxigraph RDF crates, fjall, uuid and
  serde_json to their latest releases.
- Updates blake3 to 1.8.9, Oxigraph to 0.5.14 with its RDF and SPARQL crates, Rudof to
  0.3.50, and the other dependencies to their latest releases. The native SHACL engine rejects
  the new SHACL 1.2 forms `sh:targetWhere` and `sh:nodeByExpression` as unsupported.
- Upserts and patches of a root data entity write its type, name and root `hasPart` link again
  under their new dot, so a concurrent `plan_remove_data` cannot leave the edited entity
  without them: the concurrent write wins.
- A new graph no longer copies the list of all graphs of the search index, but a small part of it.
- The search index costs far fewer disk syncs under constant writes. It writes with one indexing
  thread, and after a background commit it rests nine times as long as the pass took, at most one
  second. Changes in that time share the next commit. `flush_search_updates` and repairs end the
  rest at once, and none follows a flush.
- The text search keeps up with more writes than before. It prepares queued texts in up to four
  threads while the last ones are committed, takes more of them at once, and makes the files of a
  commit durable side by side. A rest and the pass before it take at most one second together.
- A search with many hits of the same score unpacks only those that can still enter the result.
- A crate that passes several checks is parsed once. The quads of crates read lately stay in
  memory, up to 32 MiB per process. An export reads each subject once.
- A SPARQL query on one chosen graph no longer waits until the query index covers the commits of
  other graphs.
- `create_crate` for a graph that somebody created or filled meanwhile fails with
  `StalePreparedState` instead of adding to that content.
- `create_crate` refuses a `datePublished` that is no date, as `validate_create_crate` does.
- With `WalAlreadyDurable`, `create_crate` and `apply_rocrate_with` build what the caller accepted
  before, also if its date has a form that is refused today, or if its descriptor names another
  version of RO-Crate than its context.
- A search rebuild commits the index once per pass instead of once per subject.
- A rebuild of the text index ends also while others write without a pause. What is written during
  the rebuild is found once it has ended, or once it waits for a graph that cannot be indexed.
- The text index finds documents by short hashes of their graph and subject instead of four long
  names, and the search worker reads its queue in sorted pages. A small document costs more than
  a third less processor time there.
- Commits of graphs without a SHACL binding no longer wait for each other. Bindings, their data
  graphs and their shapes graphs keep the exclusion they had.
- The query index and the search queue follow a commit instead of being part of it. One worker
  applies the changes of many commits at once. Queries wait for it, so they still see every
  commit that ended before them; after about a second they read the source rows or fail. Status
  calls and SHACL validation wait the same way, and the status is `Building` if the index is
  still behind. A commit of many changes, or one that finds the index half a second behind,
  brings it up to date itself. A receipt states the query view as pending until the index covers
  it, and new receipts carry no search token.
- A pass of the query index is shorter. It hands sorted keys to its blocks, reads each new term
  once, and prepares the next part of the queue while it commits one.
- The query index keeps no rows of its own for the triples within a graph of up to 512 quads, which
  are read from the graph itself. A graph that grows past the limit gets these rows in one commit
  and loses them again at half of it.
- Up to 192 rows of the query index and of the search queue lie in one stored row, and so do up to
  256 counters or 64 names of ids. The index worker gathers commits for 200 ms, unless a query
  needs them earlier, and writes them sorted. A small document costs less than one row in the
  index. The format of the index is now 7. The first opening builds an earlier index again before
  it returns.
- A new term is one row with its text and its id in the query index. The index worker writes it, and
  until then the text waits in the queue of the index and in memory.
- A receipt is one row in place of five and is replaced instead of removed. At least the next 4,096
  changes leave it there. The first opening converts earlier receipts.
- A graph of up to 128 quads is one row with its quads, dots, clock, policy, metadata and
  diagnostics. That saves about ten rows per small document. It gets rows of its own when it grows
  past that and becomes one row again at a quarter of it. The disk format is now `1.1`: stores of
  format `1.0` open unchanged, and earlier releases refuse a store that this one has opened.
- Changes of one graph wait for each other for at most 60 seconds and then fail with a `Conflict`.
  They commit in transactions, also in the functions of the node, so nothing is decided on rows
  that change before the commit.
- Installing a graph snapshot is one commit with its diagnostics.
- Content, policy, diagnostics and the receipt of one document are one commit. With
  `CraqleRequestDurability::Durable` that commit itself reaches the configured durability. The
  policy is still a second commit in two cases. A write that Craqle itself publishes through Irokle
  commits the content first, so set a stricter policy before the content that needs it. A new graph
  from `commit_prepared_rocrate_document` begins with the default policy, which names nobody.

### Fixed

- `export_rocrate` contains every visible entity. Files inside a folder that only the folder lists,
  and entities that no other entity names, were left out, and saving the exported document deleted
  their descriptions.
- The exports keep all names and descriptions of the root and all specifications of the descriptor,
  with their languages. Of several values they kept the last one as plain text.
- The exports write a type in full if the context of the document lacks its short form or gives it a
  meaning of its own. `http://schema.org/Gene` in a crate of version 1.1 was read back as `./Gene`.
- `plan_patch_data`, `plan_patch_contextual`, `plan_remove_data` and
  `plan_rocrate_document_checked` refuse with `SyncInputRejected` what `merge_batch` rejects for its
  content, such as an address with a space, an invalid language tag or a term of more than 4 MiB.
  Before, the plan succeeded and every later merge of it failed.
- `export_rocrate` and `export_rocrate_summary` show one state of the graph. If a write came in
  between, an export could show the new title with the old list of files. An export now reads again
  if the graph changed meanwhile. After three tries it lets the writers of the graph wait once. Two
  states can still mix during a repair that leaves the version of the graph as it was.
- `install_graph_snapshot` and the first merge into a graph create the graph together with its
  content. If the node stopped or the store refused in between, an empty graph was left. An empty
  snapshot still creates its graph.
- A mutation receipt states a persistence only after the store has reached it. Before, it could show
  `FullySynced` shortly before the sync, also if that sync then failed. A status question that ran
  at the same time could also set the persistence back to `Pending`.
- The receipt of a change of SHACL rules stays `Pending` while a graph that these rules judge still
  waits for its validation. Before, it could already say `Complete`.
- A write is no longer lost if `install_graph_snapshot` brought earlier writes of the same actor
  into a store that had none of them, for example a new store with the actor of an old one. The next
  write got a counter of the snapshot again, and installing that snapshot once more removed it.
  The same holds after `reconcile_graph` put back an earlier state of the graph.
- A change is no longer lost for the text search. If a pass ran at the moment at which a change was
  stored, it could index the earlier text and note the change as done. The search then showed the
  earlier text, missed a new document or still found a removed text, until the document changed
  again or its graph was indexed anew. The stored documents were always right. The main branch has
  had this fault since 2026-09-23, no release has it. The update does not repair what was lost
  before, `reindex_search` does.
- `reindex_search` fails in a build without the feature `search`. It answered with success there and
  took the search work off the queue, so a later build with search did not find these texts.
- `reindex_search` goes on when it cannot index a graph, for example since one of its texts is too
  large. It ended there before. At the end it returns the new error
  `CraqleError::ReindexIncomplete`, which lists these graphs. The search keeps what was last
  published of them, and all others are indexed. A graph that is deleted meanwhile is no error.
- Documents no longer stay out of the text search because others came before them. A document
  that did not fit into the rest of a pass was noted as too large for good, and so could be the
  ones behind it. Now it stays queued, the next pass begins with it, and only a document that is too
  large for the budget of one pass or has more than 2,048 searchable values is left out, with a
  warning in the log. A graph that is left out for such a document is tried again with each later
  change. What was noted this way is tried again once after the update, and when the store opens
  with a larger memory budget than before.
- The text search finds what was indexed before right after a store opens again, also while a too
  large text is left out. If a graph had been created, deleted or indexed as a whole since then, it
  found nothing until the index was built anew. The other documents of the graph with that text
  stayed out until the text was corrected or the store opened once more. If the index itself had
  been replaced, each document stayed out until it changed or that text could be indexed. The main
  branch has had this fault since 2026-09-23, no release has it.
- Documents come back into the text search once the unreachable entities of their graph fit the
  memory budget again. Before, each of them stayed out until it changed itself.
- A flush while a new text index is first built no longer fails with `CorruptDerivedData` when work
  joins a graph that is being indexed, or when a graph is created or deleted while that index is
  completed. With an empty graph every later flush failed too, and after a restart the text search
  found nothing.
- A store that lost the folder of its text index finishes the new index also when graphs were
  deleted before or are deleted meanwhile. Flushes could fail with `CorruptDerivedData` there.
- A flush ends also when a graph that it waits for is indexed anew for later changes, or when such
  graphs hold all the memory that the budget allows for them, also if they are deleted meanwhile.
- While a text index is first built, a flush no longer waits for each later change of a graph that
  cannot be indexed. It ends with the error of that graph.
- When a graph that is indexed as a whole fails, for example at a too large text, and changes at that
  moment, the search no longer finds texts that were removed from it. What the failed try had
  indexed was published with the next one. The main branch has had this fault since 2026-12-24, no
  release has it.
- The deletion of a graph while its changes are read for the text search or while it is indexed as
  a whole no longer fails the flushes that wait at that moment. They can still end with the error of
  a too large document if indexing that graph had already failed once for it.
- Opening a store no longer builds the whole text index again because one graph is empty or still
  waits to be indexed. Until that was done, the text search found nothing.
- `delete_graph` and `set_policy_with` check the right of the caller when they have the graph. A
  right that was withdrawn while they waited for it no longer counts.
- `reconcile_graph`, the calls that retry, acknowledge or delete a rejected record and the repair of
  a topic cursor also check the right when they have the graph.
- Two policies that are set at the same time get different tags, so all replicas keep the same one.
- Exports, `describe_subject`, search results with properties, plans, validations and previews no
  longer show content that was stored with a stricter policy after the right was checked.
- `shacl_bindings` and `shacl_binding_statuses` check the right again if the policy of the data
  graph changed while they read.
- `compile_shacl`, `compile_rocrate_policy` and `bind_shacl` check the right to the rules and to
  everything they import before they answer, also when they answer with an error. Before, only the
  rules and their direct imports were checked ahead of an error.
- `prepare_rocrate_document` answers `StalePreparedState` if the policy of the graph changed after
  the right was checked, so a prepared document holds nothing the caller may not read.
- A SPARQL update finds its changes again if its graph changed while it waited, within the deadline
  of the call. Two updates that replaced the same value left both new ones.
- `list_rejected_replication_records` leaves out records without a graph and graphs that the caller
  may not read, instead of failing. Creating a deleted graph is checked by the last policy of that
  graph, and `bind_shacl` checks the right to read the rules again right before it binds them.
- The text search finds a graph only by words of a revision that the caller could read. After a
  private graph became public, words of its private text found it until the index had caught up.
  A graph that opens to more readers is indexed again and comes to them with that. The index is
  built again in the background after the first opening, since it now keeps the policy of a text.
- Reconciliation no longer fails with an expired cursor after a local topic reset that keeps
  the genesis, once the topic again holds every own record the cursor consumed. It resets the
  cursor to the start of the new epoch and replays the topic; records the graph already holds
  apply as duplicates.
- After such a reset, the node publishes nothing to the topic while the topic lacks own records
  the graph already applied, so Irokle cannot reuse their sequences.
- A cursor that names another topic genesis stays fenced, since that genesis may reuse actor
  sequences. Until it is repaired, the node publishes no mutation, policy or deletion to the
  topic, and history restores treat its records as not applied.
- Child data entity appends reconcile the graph topic before authorization, like root appends.
- A topic that stays fenced no longer fails `reconcile_irokle` or the open. It stays stalled and
  logs one warning until its cursor is repaired, while other graphs open and sync. Other
  reconcile failures still fail the pass and the open.
- The once-per-topic fence warning forgets topics that left the local topic list, so a topic
  that rejoins later warns again.
- `add_irokle_peer` and `remove_irokle_peer` are refused while the graph's topic is fenced.
- That refusal also covers a deleted graph, whose topic keeps its reverse binding and cursor
  after the forward mapping is gone.
- A search index commit also syncs the index folder, so a power loss cannot bring back an older
  index after its work was acknowledged.
- Creating a search index on disk no longer opens its folder as a file, which Windows refuses.
- An unreadable search index no longer stops the node from opening. It is created anew and rebuilt
  from the graph store. Other errors, such as a denied access or a full disk, still stop the open.

## 0.3.1 - Unreleased

### Changed

- Integrates Irokle 0.3.1 at revision `4a35e112b4468f7bba5359cfbee14f221d05807e`.
- Updates fjall, uuid, thiserror and the rudof SHACL crates to their latest releases.
- SHACL shapes graphs that use the SHACL 1.2 `sh:subsetOf` constraint now fail
  to compile with an unsupported component error.

## 0.3.0 - Unreleased

### Changed

- Source fallback for an explicit graph union deduplicates visible triples under
  query hash limits, preserving bag multiplicity in later joins and aggregates.
- Queries honor a single `FROM` graph and authorized `FROM NAMED` graphs. Repeated
  dataset names are deduplicated; multiple distinct default graphs in `FROM` or
  update `USING` are rejected explicitly because RDF-merge semantics are unsupported.
- Local writes store literal aliases such as `"x"^^xsd:string`, escaped characters
  and upper-case language tags in their canonical N-Triples form, so equal RDF
  literals match in patterns, joins, DISTINCT and GROUP BY. Deletes also remove the
  raw spelling written by earlier versions. Replicated events and snapshots keep
  their signed spelling but apply to the canonical quad, and the first open merges
  aliases that earlier versions stored under their raw spelling.
- Integrates Irokle 0.3.0 at revision `f3770c5186d34603753e26912b6450d077680205`.
- Requires Rust 1.97.1 or newer. Craqle's authoritative RDF disk format remains `1.0`.
- Background maintenance retries failed search entries and rebuilds uncovered query
  indexes. Rebuilds prepare an inactive index and replay concurrent source changes
  before a short publication fence.
- Dropping a node joins its maintenance worker; an active storage or search call
  must finish before shutdown completes.
- Query statistics, explain, and analyze keep only timings, result counts, the
  query form, and a fingerprint of the query text unless the authorizer reads every
  graph. The physical plan, join choices, fast-path kind, access paths, estimates,
  and store counters can depend on unreadable graphs, so they are withheld and the
  plan root reports `QueryPhysicalOperator::Withheld`. `details_withheld` on
  `QueryPlan` and `QueryExecutionStatistics` tells a withheld zero from a measured
  one. `Authorizer::reads_all` defaults to `false`; `AllowAllAuthorizer` returns `true`.
- Search fails with `CorruptDerivedData` when a live index document has missing or
  malformed metadata, and queues a reindex of its graph, instead of skipping it.
  Damage without a readable graph scope, or beyond 64 pending graphs, queues a
  whole search rebuild. A repair stays pending until the store accepts it, and a
  late report from an older search view cannot replace a current one. A whole
  rebuild ends by deleting every document outside the published and staged
  generations, so damaged records with no usable scope or key are removed.
- A query over exactly one explicit graph reads that graph's own index range,
  including counts from its per-graph counters, instead of scanning the union of all
  graphs and discarding rows from others. Results are unchanged. Larger graph lists
  and policy-based default unions still use the union scan with visibility checks.
- Join planning for one explicit graph estimates predicate and total rows from that
  graph's own counters, so unrelated graphs no longer change the chosen join.
- Join planning inside `GRAPH ?g` treats an unbound `?g` as a shared join variable
  bound by the first match, instead of as already bound. Patterns connected only
  through `?g` now form one join chain, which roughly halves typical dataset searches.
- `SELECT DISTINCT` over `GRAPH ?g { ... }` and `COUNT(DISTINCT ?g)` grouped by
  pattern variables run a native graph-level plan over the query index. It joins index
  ranges in memory, keeps only the variables the result needs, and stops at the first
  match when a graph only has to exist. Results are unchanged. Disabling fast paths in
  `QueryOptions` keeps the general evaluator; explain still shows the general plan.
- A query reads each graph's metadata, clock, and diagnostics at most once, and by range
  when it visits many graphs. Mappings from query index IDs to terms are shared between
  queries of one index generation. Explicit graph lists skip unlisted graphs before any
  visibility check.
- Default-union queries, statistics, prepared execution, explain, and analyze fail
  with the store error when a graph policy cannot be read. Earlier versions hid
  that graph and could return fewer rows, a smaller count, or a false `ASK`.
  A missing or denying policy still hides the graph.
- SHACL evaluates the property shapes of shapes reached through `sh:node`, `sh:or`,
  `sh:and`, `sh:not`, `sh:xone` and `sh:qualifiedValueShape`, including on
  incremental validation. Earlier versions skipped them, so these nested checks
  could pass or fail wrongly.
- SHACL checks the property shapes of a property shape on each value node of its
  path, as the SHACL specification requires. Earlier versions checked them on the
  parent's focus node, so a chain such as book, author, name could fail wrongly.
- A search flush on a node that still owes a whole search rebuild now finishes while
  writes continue. Earlier versions could keep extending the flush to every new write,
  so the rebuild never completed and the flush never returned.

### Added

- Fixed-target search flush receipts, request cancellation, and explicit timed
  shutdown that retains ownership of unfinished maintenance.
- Mutation receipts with separate acceptance, durability, and repair outcomes.
  Keyed mutations first return an admission ticket, then apply when that ticket
  is supplied; expired tickets cannot silently repeat a mutation.
- Authorized graph reconciliation from retained history or a verified healthy
  snapshot, with a durable backup and an audit of the replacement.
- Explicit process and store memory reservations shared by live stores.
  A default `MemoryBudget` shrinks its store share toward the minimum as live
  stores fill the process budget; explicit budgets keep their exact sizes.
- Graph history for Irokle-backed graphs. `graph_heads` lists the current heads.
  `history_log` pages signed operations newest first with parents, actor, sequence
  and recorded quad changes. `compare_history` returns the quad changes and any
  RO-Crate context or license change between two head sets. `project_history`
  replays heads into a separate disposable store. `restore_history` writes the
  quads, context and license at chosen heads as one new validated local mutation,
  never rewriting history. It first applies outstanding records of the graph's
  topic and diffs against the store, failing with a conflict if a head is still
  unapplied. A caller `MutationId` makes a repeated restore return its first
  result. The id names the graph, heads, expected heads and commit of the restore,
  so a retry after a failed publish recomputes the changes against the current
  store, and a different restore with the same id fails. The optional expected-heads fence is best effort, not compare-and-swap:
  Irokle can admit a remote operation after the check, and `HistoryRestored::extends`
  reports whether the new operation's parents are exactly the fenced heads. Every
  call checks graph permissions first and fails with `HistoryError` instead of
  returning partial results when its bounds are exceeded. Records that cannot be
  decoded, target another graph, or were rejected by the store are listed as
  rejected and skipped in every replay, as reconciliation skips them.
- Commit metadata for graph history. `CommitInfo` holds a message, author name, author
  email, author time in Unix milliseconds, the author's time zone offset in minutes, and
  `sources`: `HistoryPoint` heads of other graphs, such as a fork point or a merged
  branch. The caller sets every field; Craqle stores sources without checking that they
  exist. The info is signed into a new `CraqleGraphEvent::CommittedMutation` event, so
  every peer reads the same commit from `HistoryOperation::commit`.
  `apply_mutation_with` takes a `MutationCommit`, `apply_rocrate_with` takes a
  `RoCrateWrite` with the arguments of
  `apply_rocrate_document_checked_with_policy_and_durability_as` plus an optional commit,
  and `HistoryRestore::commit` records a revert message. The `CommitInfo::MAX_*` bounds
  limit the message, author name and email, time zone offset, number of sources, and
  heads per source. An author field with a control character, a source without heads, a
  repeated source graph or head, or a source naming the commit's own graph is also invalid.
  Invalid info fails a local write with `InvalidInput` and makes a replicated record a
  rejected record. A write with a commit that cannot publish an Irokle event, because
  replication is off or its durability does not publish, fails unchanged. A write that
  changes nothing publishes no event and stores no commit: `apply_rocrate_with` returns an
  empty batch and `restore_history` returns `None`. Commit metadata is not part of a
  mutation id's request, except for a restore, so retrying a published mutation keeps
  its first commit.
- `QueryOptions::results_only()` runs a query without per-operator statistics.
  `QueryOptions::default()` still collects them for compatibility.
- `CraqleNode::search_with_options` accepts `SearchOptions` with cancellation and a
  timeout. Either stops the search with an error instead of returning partial hits.
  `search_graphs_with` and `search_resources_with` apply the same options to
  graph-scoped and hydrated search. One budget covers setup, scoring, the final
  permission recheck, and hydration, and an ended budget fails even when nothing
  matches. Checks are cooperative, so this is not a strict wall-clock bound.
- `?s fts:complete true` in the FTS `SERVICE` returns every matching resource instead
  of the top-ranked page. It cannot be combined with `fts:limit` or `fts:score`. More
  matches than the query's intermediate-row limit or the search memory share fail with
  an error instead of returning a partial answer.

### Upgrading from 0.2

- Query and update limits cover storage reads and materialized results while
  preserving supported SPARQL operators. Generic evaluator buffers are not fully
  accounted for, and cancellation inside those operators remains cooperative.
- Search-disabled builds retain index repair debt and report search flush as
  unsupported. Reopening with search enabled repairs that debt before coverage
  can be certified.

- Applications that depend directly on Irokle must use the same revision as Craqle,
  or use the `craqle::irokle` re-export so both libraries share identical types.
- Upgrade replication peers together: Irokle 0.3 uses the `irokle/sync/2` protocol.
  Peers without `CraqleGraphEvent::CommittedMutation` reject such records. Exhaustive
  matches over `CraqleGraphEvent` need an arm for it; it is appended last, so stored
  events keep decoding.
- Back up Irokle's Fjall database before its first open with this version. Irokle
  upgrades schema 1 to schema 2 in place and resumes an interrupted migration.
  Older Irokle binaries reject schema 2; rollback requires the pre-upgrade backup.
- Topic cursors stored by 0.2 carry no branch fence. Reconciliation replays such a
  topic from its start; records a graph clock already covers apply as duplicates.
- Derived-index repair preserves surviving RDF source state. It cannot reconstruct
  source events lost by older bugs without an authoritative history or healthy replica.
- `SHACL_COMPILER_MODEL_VERSION` is now 3 because nested SHACL checks changed.
  Stored validation reports from earlier versions read as pending and are recomputed
  once, by full validation, on the next write or revalidation of their binding.

## 0.2.0 - 2026-08-22

### Added

- Persistent qv query indexes and prepared SPARQL execution.
- Native Craqle SHACL Core Subset v1 compilation, validation, policy binding,
  status, and bounded recovery APIs.
- RO-Crate 1.1, 1.2, and 1.3 import and export handling.
- Stable high-level public error categories and an authoritative disk-format
  marker.
- Durable graph tombstones, deterministic tagged policy events, a replication
  rejection ledger, and audited topic-cursor repair.
- Production `QueryLimits`, `UpdateLimits`, and `RoCrateImportLimits`.

### Changed

- `SyncAll` is the default local persistence mode. `Buffer` is available only
  through an explicit caller choice.
- Explicit graph query, prepared execution, explain, analyze, statistics, and
  SPARQL Update entry points require an `Authorizer` and fail the whole request
  if any selected graph is unreadable or missing.
- Public trusted-import, unchecked-write, local-update, closure-visibility, and
  physical-path bypasses were removed or confined to crate-private tests.
- Structural RO-Crate checks and SHACL enforcement use separate `WriteChecks`;
  one option cannot disable both.
- The SHACL API uses `ShaclProfile::CoreSubsetV1`, `ShaclWritePolicy`,
  `ShaclEvaluationMode`, domain-prefixed option/report names, and an independent
  `ShaclBlockingSeverity` write threshold.
- Durable source and qv keyspaces are read authorities. Graph-generation-tagged
  caches are bounded, and independent graph commits no longer hold one global
  in-memory index lock across Fjall commit or sync.
- Ordinary RO-Crate import uses the prepared-document path, bounded encoded
  sorted diffs, and atomic data-plus-render-hint commits. Export cursors are
  versioned, graph-bound, version-bound, and checksummed.
- Distribution is the Linux-only `v0.2.0` Git tag with exact Git dependency
  revisions. Craqle 0.2 is not a crates.io package.

### Fixed

- Degraded `COUNT(DISTINCT ?o)` no longer assumes object adjacency in GSPO
  order. Every count cursor declares subject, object, or no grouping; unmatched
  grouping uses a `max_hash_entries`-bounded exact set and never approximates.
- SPARQL `DELETE/INSERT WHERE`, `WITH`, `USING`, graph variables, and write
  targets use authorization-aware visibility. Private bindings cannot be copied
  into a writable public graph.
- Writes to tombstoned graph IDs return `GraphDeleted`; replicated writes and
  unauthorized/malformed/unsupported/corrupt records are durably rejected
  before cursor advance, with idempotent `seen_count` updates.
- Remote policy changes deny by default, require `RemotePolicyAuthorizer`, and
  converge by total `PolicyTag` order.
- Corrupt topic cursors fail with `CorruptAuthoritativeData` and never reset to
  zero.
- Query and update limits are enforced during evaluation and materialization;
  a breach returns one error rather than a partial result.
- RO-Crate input bounds, calendar-valid dates, atomic render hints, and typed
  invalid export cursor failures are enforced.
- Recursive SHACL shapes and RDF-star terms fail explicitly as unsupported.
- Search calls return `Unsupported` when the `search` feature is disabled.
- Stale markdown signatures were replaced by a compiled end-to-end API example.

### Performance

- The retained 10K Craqle/Oxigraph diagnostic reported roughly 2.5x to 4.9x
  typical gains, roughly 1.7x for one-or-more path, roughly 3.2x for exact
  count, and roughly 4.8x for triangle (2.54 ms versus 12.28 ms). The corrected
  triangle ratio is about 0.207; the incompatible earlier value was an
  arithmetic error.
- Retained internal evidence measured EXISTS and NOT EXISTS count fast paths at
  roughly 25x and 28x faster than generic evaluation.
- Retained native cached SHACL validation was roughly 40x faster at 10K and
  roughly 9.9x faster at 1M than the external-copy path.
- The post-count-change 1M Craqle/Oxigraph comparison was not rerun. Short 10K
  measurements are diagnostic, not production-tail results. No new benchmark
  was required or run for this release.

### Compatibility

- v0.2.0 begins the documented 0.2.x compatibility line.
- Linux is the only supported platform. Rust 1.91 is the measured all-feature
  MSRV.
- Authoritative disk format `1.0` fails closed for missing, malformed, or
  unknown future format markers.

### Known limits

- Craqle SHACL Core Subset v1 is bounded; full SHACL Core is not claimed.
- SHACL-SPARQL, SHACL-JS, SHACL-AF, remote imports, RDF-star, and other listed
  unsupported forms fail explicitly.
- Recursive shapes are unsupported in 0.2.

### Migration from 0.1.x

The first 0.2 deployment uses a new empty database. Craqle does not silently
adopt a non-empty unmarked 0.1 store; export authoritative data with the old
release and import it into a new 0.2 store.
