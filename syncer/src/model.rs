//! Turns ledger updates into the rows and edges written to SurrealDB.
//!
//! Tables:
//!
//! | table         | record id                                    |
//! |---------------|----------------------------------------------|
//! | `transaction` | `transaction:<offset>`                       |
//! | `created`     | `created:<contract_id>`                      |
//! | `exercised`   | `exercised:[<offset>, <node_id>]`            |
//! | `party`       | `party:<party_id>`                           |
//! | `sync_state`  | `sync_state:singleton` / `sync_state:stream` |
//! | `package`     | `package:<package_id>`                       |
//!
//! Relation tables, each with a stable edge
//! id so that replaying an update never creates a second edge:
//!
//! | relation      | in → out                         | edge id                  |
//! |---------------|----------------------------------|--------------------------|
//! | `action`      | transaction → created/exercised  | `[offset, node_id]` of the child |
//! | `consequence` | exercised → created/exercised    | `[offset, node_id]` of the child |
//! | `target`      | exercised → created              | `[offset, node_id]` of the exercise |
//! | `consumes`    | exercised → created              | `[offset, node_id]` of the exercise |
//! | `requested`   | party → transaction              | `[party_id, offset]`     |
//!
//! Topology (party-to-participant hosting, from `TopologyTransaction` updates)
//! is an append-only log, so it is stored as records with record links rather
//! than as graph edges per event. Only the current hosting state is an edge:
//!
//! | table / relation | record id / in → out | holds |
//! |------------------|----------------------|-------|
//! | `participant`    | `participant:<participant_id>` | display name |
//! | `topology_event` | `topology_event:[<offset>, <index>]` | one hosting change, with `party` and `participant` record links |
//! | `hosted_on`      | party → participant, id `[party_id, participant_id, synchronizer_id]` | current permission on that synchronizer, `active`, offsets |
//!
//! Where a contract is lives on its `created` row (see [`Location`]):
//! `synchronizer_id`, `reassignment_counter`, and `in_flight` /
//! `reassigning_to` between an unassign and its assign. An unassign never
//! consumes a contract: it stays active while it moves.

use std::collections::{BTreeSet, HashMap, HashSet};

use client::active_contracts::ActiveContract;
use client::packages::PackageInfo;
use client::utils::{
    extract_contract_ids_from_value, extract_edges, structure_markers_from_transaction,
};
use ledger_api::v2::{
    CreatedEvent, ExercisedEvent, GetUpdatesResponse, Identifier, ParticipantPermission,
    Reassignment, TopologyTransaction, Transaction, event::Event, get_updates_response::Update,
    reassignment_event::Event as ReassignmentKind, topology_event::Event as TopologyKind,
};
use surrealdb::types::{Array, Number, Object, RecordId, ToSql, Value};

use crate::daml_value::{daml_to_value, record_to_value, timestamp_to_datetime};

pub const TRANSACTION: &str = "transaction";
pub const CREATED: &str = "created";
pub const EXERCISED: &str = "exercised";
pub const PARTY: &str = "party";
pub const SYNC_STATE: &str = "sync_state";
pub const PACKAGE: &str = "package";

pub const ACTION: &str = "action";
pub const CONSEQUENCE: &str = "consequence";
pub const TARGET: &str = "target";
pub const CONSUMES: &str = "consumes";
pub const REQUESTED: &str = "requested";

pub const PARTICIPANT: &str = "participant";
pub const TOPOLOGY_EVENT: &str = "topology_event";
pub const HOSTED_ON: &str = "hosted_on";

/// A record to upsert: `UPSERT <id> MERGE <data>`.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub id: RecordId,
    pub data: Object,
}

/// An edge to insert into a relation table, with a stable id.
#[derive(Debug, Clone, PartialEq)]
pub struct Edge {
    pub id: RecordId,
    pub from: RecordId,
    pub to: RecordId,
}

/// Where a contract is, merged into its `created` row.
///
/// Changes are ordered by `location_seq` (twice the reassignment counter,
/// plus one once assigned), not by offset: a participant connected to both
/// synchronizers may see an assign before the matching unassign. A change
/// older than what the row holds is skipped, and a change for a contract
/// with no `created` row is dropped.
#[derive(Debug, Clone, PartialEq)]
pub struct Location {
    /// The `created` record.
    pub id: RecordId,
    /// Fields merged into the row; always holds `location_seq`.
    pub data: Object,
}

/// A change to the `hosted_on` edge between a party and a participant on one
/// synchronizer.
/// Changes are applied in offset order, and one older than what the edge
/// already holds is skipped, so replaying updates never rolls the state back.
#[derive(Debug, Clone, PartialEq)]
pub struct Hosting {
    pub id: RecordId,
    pub from: RecordId,
    pub to: RecordId,
    /// Fields merged into the edge; always holds `last_offset`.
    pub data: Object,
}

/// Everything one or more ledger updates write to the database.
///
/// Rows of the same kind are grouped so a whole batch is written with a fixed
/// number of statements, no matter how many updates it holds.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WriteBatch {
    pub transactions: Vec<Row>,
    pub parties: Vec<Row>,
    pub created: Vec<Row>,
    /// `created` rows written only when the contract has none yet: a
    /// contract first seen through an assignment.
    pub created_if_new: Vec<Row>,
    /// Contract locations, applied after the `created` rows.
    pub locations: Vec<Location>,
    pub exercised: Vec<Row>,
    pub action: Vec<Edge>,
    pub consequence: Vec<Edge>,
    pub target: Vec<Edge>,
    pub consumes: Vec<Edge>,
    pub requested: Vec<Edge>,
    pub participants: Vec<Row>,
    pub topology_events: Vec<Row>,
    pub hosting: Vec<Hosting>,
    /// `package` rows (name and version of a package id), added by
    /// [`crate::packages::PackageResolver`] before the batch is written.
    pub packages: Vec<Row>,
    /// Package ids referenced by the templates in this batch.
    pub package_refs: BTreeSet<String>,
    /// Highest update offset in the batch, used as the resume point.
    pub max_offset: Option<i64>,
}

impl WriteBatch {
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0 && self.max_offset.is_none()
    }

    /// Number of records plus edges in the batch.
    pub fn row_count(&self) -> usize {
        self.transactions.len()
            + self.parties.len()
            + self.created.len()
            + self.created_if_new.len()
            + self.locations.len()
            + self.exercised.len()
            + self.action.len()
            + self.consequence.len()
            + self.target.len()
            + self.consumes.len()
            + self.requested.len()
            + self.participants.len()
            + self.topology_events.len()
            + self.hosting.len()
            + self.packages.len()
    }

    /// Records the package id of a template or interface id.
    fn add_package_refs(&mut self, id: &Option<Identifier>) {
        if let Some(id) = id {
            self.package_refs.insert(id.package_id.clone());
        }
    }

    /// Appends another batch to this one.
    pub fn extend(&mut self, other: WriteBatch) {
        self.transactions.extend(other.transactions);
        self.parties.extend(other.parties);
        self.created.extend(other.created);
        self.created_if_new.extend(other.created_if_new);
        self.locations.extend(other.locations);
        self.exercised.extend(other.exercised);
        self.action.extend(other.action);
        self.consequence.extend(other.consequence);
        self.target.extend(other.target);
        self.consumes.extend(other.consumes);
        self.requested.extend(other.requested);
        self.participants.extend(other.participants);
        self.topology_events.extend(other.topology_events);
        self.hosting.extend(other.hosting);
        self.packages.extend(other.packages);
        self.package_refs.extend(other.package_refs);
        self.max_offset = match (self.max_offset, other.max_offset) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
    }

    /// Human-readable dump of the batch, for the `print-surql` command.
    pub fn to_surql_preview(&self) -> String {
        let mut out = String::new();
        let rows = [
            ("transactions", &self.transactions),
            ("parties", &self.parties),
            ("created", &self.created),
            ("exercised", &self.exercised),
            ("participants", &self.participants),
            ("topology_events", &self.topology_events),
            ("packages", &self.packages),
        ];
        for (name, rows) in rows {
            for row in rows {
                out.push_str(&format!(
                    "-- {name}\nUPSERT {} MERGE {};\n",
                    row.id.to_sql(),
                    row.data.to_sql()
                ));
            }
        }
        let edges = [
            (ACTION, &self.action),
            (CONSEQUENCE, &self.consequence),
            (TARGET, &self.target),
            (CONSUMES, &self.consumes),
            (REQUESTED, &self.requested),
        ];
        for (name, edges) in edges {
            for e in edges {
                out.push_str(&format!(
                    "INSERT RELATION IGNORE INTO {name} {{ id: {}, in: {}, out: {} }};\n",
                    e.id.to_sql(),
                    e.from.to_sql(),
                    e.to.to_sql()
                ));
            }
        }
        for r in &self.created_if_new {
            out.push_str(&format!(
                "-- created (only if missing)\nUPSERT {} MERGE {};\n",
                r.id.to_sql(),
                r.data.to_sql()
            ));
        }
        for l in &self.locations {
            out.push_str(&format!(
                "-- location (applied only if newer than the stored one)\nUPDATE {} MERGE {};\n",
                l.id.to_sql(),
                l.data.to_sql()
            ));
        }
        for h in &self.hosting {
            out.push_str(&format!(
                "-- {HOSTED_ON} (applied only if newer than the stored edge)\n{{ id: {}, in: {}, out: {}, data: {} }};\n",
                h.id.to_sql(),
                h.from.to_sql(),
                h.to.to_sql(),
                h.data.to_sql()
            ));
        }
        out
    }
}

pub fn transaction_id(offset: i64) -> RecordId {
    RecordId::new(TRANSACTION, offset)
}

pub fn created_id(contract_id: &str) -> RecordId {
    RecordId::new(CREATED, contract_id)
}

pub fn exercised_id(offset: i64, node_id: i32) -> RecordId {
    RecordId::new(EXERCISED, offset_node_key(offset, node_id))
}

pub fn package_id(package_id: &str) -> RecordId {
    RecordId::new(PACKAGE, package_id)
}

pub fn party_id(party: &str) -> RecordId {
    RecordId::new(PARTY, party)
}

fn offset_node_key(offset: i64, node_id: i32) -> Array {
    Array::from(vec![
        Value::Number(Number::Int(offset)),
        Value::Number(Number::Int(i64::from(node_id))),
    ])
}

fn edge(table: &str, key: Array, from: RecordId, to: RecordId) -> Edge {
    Edge {
        id: RecordId::new(table, key),
        from,
        to,
    }
}

fn strings(items: &[String]) -> Value {
    Value::Array(items.iter().cloned().collect())
}

/// The short name of a party (`alice` for `alice::1220...`), used as its label.
fn party_display_name(party: &str) -> &str {
    party.split("::").next().unwrap_or(party)
}

/// `{ package_id, package_name, package, module_name, entity_name }` of a
/// template or interface id.
///
/// `package` links to the `package:<package_id>` record, so
/// `template.package.package_version` reads the version once the syncer has
/// looked it up. `package_name` comes from the event itself and is left out
/// when the event doesn't carry it (interface ids).
fn template_value(id: &Identifier, package_name: &str) -> Value {
    let mut o = Object::new();
    o.insert("package_id", id.package_id.clone());
    if !package_name.is_empty() {
        o.insert("package_name", package_name.to_string());
    }
    o.insert("package", Value::RecordId(package_id(&id.package_id)));
    o.insert("module_name", id.module_name.clone());
    o.insert("entity_name", id.entity_name.clone());
    Value::Object(o)
}

/// The `package` row for a package's name and version.
pub fn package_row(info: &PackageInfo) -> Row {
    let mut data = Object::new();
    data.insert("package_id", info.package_id.clone());
    data.insert("package_name", info.package_name.clone());
    data.insert("package_version", info.package_version.clone());
    Row {
        id: package_id(&info.package_id),
        data,
    }
}

/// Builds the `created` row for a created event. `name_suffix` is the offset
/// for streamed events and `ACS` for contracts loaded from the active set.
fn created_row(created: &CreatedEvent, offset: i64, node_id: i32, from_acs: bool) -> Row {
    let name_suffix = if from_acs {
        "ACS".to_string()
    } else {
        offset.to_string()
    };
    let mut data = Object::new();
    data.insert("contract_id", created.contract_id.clone());
    match &created.template_id {
        Some(id) => {
            data.insert("name", format!("{}@{}", id.entity_name, name_suffix));
            data.insert(
                "template_name",
                format!("{}.{}", id.module_name, id.entity_name),
            );
            data.insert("template", template_value(id, &created.package_name));
        }
        None => {
            data.insert("name", format!("unknown@{name_suffix}"));
            data.insert("template_name", "unknown");
        }
    }
    data.insert("signatories", strings(&created.signatories));
    // The subscribed parties that see this node: its stakeholders and the
    // informees of its ancestors. A party's projection of a transaction is
    // the set of nodes listing it here.
    data.insert("witness_parties", strings(&created.witness_parties));
    data.insert("offset", offset);
    data.insert("node_id", i64::from(node_id));
    if let Some(dt) = created.created_at.as_ref().and_then(timestamp_to_datetime) {
        data.insert("created_at", Value::Datetime(dt));
    }
    if let Some(args) = &created.create_arguments {
        data.insert("create_arguments", record_to_value(args));
    }
    data.insert("from_acs", from_acs);
    Row {
        id: created_id(&created.contract_id),
        data,
    }
}

fn exercised_row(exercised: &ExercisedEvent, transaction: &Transaction) -> Row {
    let mut data = Object::new();
    data.insert("name", format!("{}@{}", exercised.choice, exercised.offset));
    data.insert("choice_name", exercised.choice.clone());
    if let Some(id) = &exercised.template_id {
        data.insert("template", template_value(id, &exercised.package_name));
    }
    if let Some(id) = &exercised.interface_id {
        data.insert("interface", template_value(id, ""));
    }
    data.insert("target_contract_id", exercised.contract_id.clone());
    data.insert("acting_parties", strings(&exercised.acting_parties));
    data.insert("witness_parties", strings(&exercised.witness_parties));
    data.insert("consuming", exercised.consuming);
    data.insert(
        "result_contract_ids",
        Value::Array(
            extract_contract_ids_from_value(&exercised.exercise_result)
                .into_iter()
                .collect(),
        ),
    );
    data.insert("offset", exercised.offset);
    data.insert("node_id", i64::from(exercised.node_id));
    data.insert(
        "last_descendant_node_id",
        i64::from(exercised.last_descendant_node_id),
    );
    if let Some(dt) = transaction
        .effective_at
        .as_ref()
        .and_then(timestamp_to_datetime)
    {
        data.insert("transaction_effective_at", Value::Datetime(dt));
    }
    if let Some(arg) = &exercised.choice_argument {
        data.insert("choice_argument", daml_to_value(arg));
    }
    Row {
        id: exercised_id(exercised.offset, exercised.node_id),
        data,
    }
}

fn transaction_row(tx: &Transaction) -> Row {
    let mut data = Object::new();
    data.insert("offset", tx.offset);
    data.insert("name", format!("TX@{}", tx.offset));
    data.insert("update_id", tx.update_id.clone());
    data.insert("command_id", tx.command_id.clone());
    data.insert("workflow_id", tx.workflow_id.clone());
    data.insert("synchronizer_id", tx.synchronizer_id.clone());
    if let Some(dt) = tx.effective_at.as_ref().and_then(timestamp_to_datetime) {
        data.insert("effective_at", Value::Datetime(dt));
    }
    if let Some(dt) = tx.record_time.as_ref().and_then(timestamp_to_datetime) {
        data.insert("record_time", Value::Datetime(dt));
    }
    if let Some(tc) = &tx.trace_context {
        let mut trace = Object::new();
        if let Some(p) = &tc.traceparent {
            trace.insert("traceparent", p.clone());
        }
        if let Some(s) = &tc.tracestate {
            trace.insert("tracestate", s.clone());
        }
        data.insert("trace_context", Value::Object(trace));
    }
    Row {
        id: transaction_id(tx.offset),
        data,
    }
}

fn party_row(party: &str) -> Row {
    let mut data = Object::new();
    data.insert("party_id", party.to_string());
    data.insert("name", party_display_name(party).to_string());
    Row {
        id: party_id(party),
        data,
    }
}

/// Converts one update from the ledger stream into the rows and edges it
/// writes. Offset checkpoints carry no data and give an empty batch.
pub fn update_to_batch(response: &GetUpdatesResponse) -> WriteBatch {
    match &response.update {
        Some(Update::Transaction(tx)) => transaction_to_batch(tx),
        Some(Update::Reassignment(r)) => reassignment_to_batch(r),
        Some(Update::TopologyTransaction(t)) => topology_to_batch(t),
        Some(Update::OffsetCheckpoint(_)) | None => WriteBatch::default(),
    }
}

/// The location of a contract: assigned to `synchronizer_id`, or, with
/// `reassigning_to`, unassigned from it and on its way there.
fn location(
    contract_id: &str,
    synchronizer_id: &str,
    reassignment_counter: u64,
    reassigning_to: Option<&str>,
    offset: i64,
) -> Location {
    let counter = i64::try_from(reassignment_counter).unwrap_or(i64::MAX / 2);
    let in_flight = reassigning_to.is_some();
    let mut data = Object::new();
    data.insert("synchronizer_id", synchronizer_id.to_string());
    data.insert("reassignment_counter", counter);
    data.insert("in_flight", in_flight);
    data.insert(
        "reassigning_to",
        reassigning_to.map_or(Value::None, |t| Value::String(t.to_string())),
    );
    data.insert("location_offset", offset);
    data.insert("location_seq", counter * 2 + i64::from(!in_flight));
    Location {
        id: created_id(contract_id),
        data,
    }
}

/// Converts a reassignment into contract locations. An unassign marks the
/// contract as in flight (it is not consumed); an assign records its new
/// synchronizer and, for a contract not seen before, writes its `created` row.
pub fn reassignment_to_batch(r: &Reassignment) -> WriteBatch {
    let mut batch = WriteBatch {
        max_offset: Some(r.offset),
        ..Default::default()
    };
    for event in &r.events {
        match &event.event {
            Some(ReassignmentKind::Unassigned(u)) => batch.locations.push(location(
                &u.contract_id,
                &u.source,
                u.reassignment_counter,
                Some(&u.target),
                r.offset,
            )),
            Some(ReassignmentKind::Assigned(a)) => {
                let Some(created) = &a.created_event else {
                    continue;
                };
                let mut row = created_row(created, created.offset, created.node_id, false);
                row.data.insert("from_assign", true);
                batch.add_package_refs(&created.template_id);
                batch.created_if_new.push(row);
                batch.locations.push(location(
                    &created.contract_id,
                    &a.target,
                    a.reassignment_counter,
                    None,
                    r.offset,
                ));
            }
            None => {}
        }
    }
    batch
}

/// Converts a transaction into its rows and edges.
pub fn transaction_to_batch(tx: &Transaction) -> WriteBatch {
    let mut batch = WriteBatch {
        max_offset: Some(tx.offset),
        ..Default::default()
    };
    let offset = tx.offset;
    let tx_id = transaction_id(offset);
    batch.transactions.push(transaction_row(tx));

    // node_id -> record id of the event, so edges can point at the right table.
    let mut node_ids: HashMap<i32, RecordId> = HashMap::new();
    for event in &tx.events {
        match &event.event {
            Some(Event::Created(created)) => {
                let row = created_row(created, created.offset, created.node_id, false);
                batch.add_package_refs(&created.template_id);
                node_ids.insert(created.node_id, row.id.clone());
                batch.created.push(row);
                batch.locations.push(location(
                    &created.contract_id,
                    &tx.synchronizer_id,
                    0,
                    None,
                    offset,
                ));
            }
            Some(Event::Exercised(exercised)) => {
                let row = exercised_row(exercised, tx);
                batch.add_package_refs(&exercised.template_id);
                batch.add_package_refs(&exercised.interface_id);
                node_ids.insert(exercised.node_id, row.id.clone());
                batch.exercised.push(row);

                let key = offset_node_key(exercised.offset, exercised.node_id);
                let from = exercised_id(exercised.offset, exercised.node_id);
                let to = created_id(&exercised.contract_id);
                batch
                    .target
                    .push(edge(TARGET, key.clone(), from.clone(), to.clone()));
                if exercised.consuming {
                    batch.consumes.push(edge(CONSUMES, key, from, to));
                }
            }
            _ => {}
        }
    }

    // Parent/child structure inside the transaction.
    let edges = extract_edges(&structure_markers_from_transaction(tx));
    let mut child_ids: HashSet<i32> = HashSet::new();
    for (edge_offset, parent, child) in &edges {
        child_ids.insert(*child);
        if let (Some(from), Some(to)) = (node_ids.get(parent), node_ids.get(child)) {
            batch.consequence.push(edge(
                CONSEQUENCE,
                offset_node_key(*edge_offset, *child),
                from.clone(),
                to.clone(),
            ));
        }
    }

    // Root events hang off the transaction; their parties requested it.
    let mut requesting: Vec<String> = Vec::new();
    for event in &tx.events {
        let (node_id, parties) = match &event.event {
            Some(Event::Created(c)) => (c.node_id, &c.signatories),
            Some(Event::Exercised(e)) => (e.node_id, &e.acting_parties),
            _ => continue,
        };
        if child_ids.contains(&node_id) {
            continue;
        }
        if let Some(to) = node_ids.get(&node_id) {
            batch.action.push(edge(
                ACTION,
                offset_node_key(offset, node_id),
                tx_id.clone(),
                to.clone(),
            ));
        }
        for p in parties {
            if !requesting.contains(p) {
                requesting.push(p.clone());
            }
        }
    }
    for p in &requesting {
        batch.parties.push(party_row(p));
        let key = Array::from(vec![
            Value::String(p.clone()),
            Value::Number(Number::Int(offset)),
        ]);
        batch
            .requested
            .push(edge(REQUESTED, key, party_id(p), tx_id.clone()));
    }

    batch
}

/// Converts a contract from the active contract set into a `created` row
/// and its location. Its offset is -1 and node id 0, since it has no
/// transaction in the graph. A contract in flight at the snapshot is loaded
/// as active and marked `in_flight`.
pub fn acs_created_to_batch(contract: &ActiveContract) -> WriteBatch {
    let created = &contract.created_event;
    let mut batch = WriteBatch {
        created: vec![created_row(created, -1, 0, true)],
        locations: vec![location(
            &created.contract_id,
            &contract.synchronizer_id,
            contract.reassignment_counter,
            contract.reassigning_to.as_deref(),
            created.offset,
        )],
        ..Default::default()
    };
    batch.add_package_refs(&created.template_id);
    batch
}

pub fn participant_id(participant: &str) -> RecordId {
    RecordId::new(PARTICIPANT, participant)
}

/// The short name of a participant (`participant1` for
/// `PAR::participant1::1220...`), used as its label.
fn participant_display_name(participant: &str) -> &str {
    let mut parts = participant.split("::");
    match (parts.next(), parts.next()) {
        (Some("PAR"), Some(name)) => name,
        (Some(first), _) => first,
        _ => participant,
    }
}

fn participant_row(participant: &str) -> Row {
    let mut data = Object::new();
    data.insert("participant_id", participant.to_string());
    data.insert("name", participant_display_name(participant).to_string());
    Row {
        id: participant_id(participant),
        data,
    }
}

/// `submission`, `confirmation` or `observation`; `None` when unspecified.
fn permission_name(permission: i32) -> Option<&'static str> {
    match ParticipantPermission::try_from(permission).ok()? {
        ParticipantPermission::Submission => Some("submission"),
        ParticipantPermission::Confirmation => Some("confirmation"),
        ParticipantPermission::Observation => Some("observation"),
        ParticipantPermission::Unspecified => None,
    }
}

/// Converts a topology transaction into `topology_event` records, the parties
/// and participants they link to, and the `hosted_on` changes they imply.
pub fn topology_to_batch(t: &TopologyTransaction) -> WriteBatch {
    let mut batch = WriteBatch {
        max_offset: Some(t.offset),
        ..Default::default()
    };
    let record_time = t.record_time.as_ref().and_then(timestamp_to_datetime);
    let mut seen_parties: HashSet<&str> = HashSet::new();
    let mut seen_participants: HashSet<&str> = HashSet::new();
    for (index, event) in t.events.iter().enumerate() {
        let (kind, party, participant, permission) = match &event.event {
            Some(TopologyKind::ParticipantAuthorizationAdded(e)) => (
                "added",
                &e.party_id,
                &e.participant_id,
                permission_name(e.participant_permission),
            ),
            Some(TopologyKind::ParticipantAuthorizationChanged(e)) => (
                "changed",
                &e.party_id,
                &e.participant_id,
                permission_name(e.participant_permission),
            ),
            Some(TopologyKind::ParticipantAuthorizationOnboarding(e)) => (
                "onboarding",
                &e.party_id,
                &e.participant_id,
                permission_name(e.participant_permission),
            ),
            Some(TopologyKind::ParticipantAuthorizationRevoked(e)) => {
                ("revoked", &e.party_id, &e.participant_id, None)
            }
            None => continue,
        };
        if seen_parties.insert(party) {
            batch.parties.push(party_row(party));
        }
        if seen_participants.insert(participant) {
            batch.participants.push(participant_row(participant));
        }

        let mut data = Object::new();
        data.insert(
            "name",
            format!("{kind}:{}@{}", party_display_name(party), t.offset),
        );
        data.insert("kind", kind);
        data.insert("offset", t.offset);
        data.insert("index", index as i64);
        data.insert("update_id", t.update_id.clone());
        data.insert("synchronizer_id", t.synchronizer_id.clone());
        if let Some(dt) = record_time {
            data.insert("record_time", Value::Datetime(dt));
        }
        data.insert("party", Value::RecordId(party_id(party)));
        data.insert("participant", Value::RecordId(participant_id(participant)));
        if let Some(p) = permission {
            data.insert("permission", p);
        }
        batch.topology_events.push(Row {
            id: RecordId::new(
                TOPOLOGY_EVENT,
                Array::from(vec![
                    Value::Number(Number::Int(t.offset)),
                    Value::Number(Number::Int(index as i64)),
                ]),
            ),
            data,
        });

        batch.hosting.push(hosting_change(
            kind,
            party,
            participant,
            permission,
            t.offset,
            &t.synchronizer_id,
        ));
    }
    batch
}

/// The `hosted_on` change for one topology event: `kind` is `added`,
/// `changed`, `onboarding` or `revoked`. Hosting is per synchronizer, so the
/// edge id holds the synchronizer: a change on one synchronizer leaves the
/// party's hosting on the others as it is.
pub fn hosting_change(
    kind: &str,
    party: &str,
    participant: &str,
    permission: Option<&str>,
    offset: i64,
    synchronizer_id: &str,
) -> Hosting {
    let mut edge = Object::new();
    edge.insert("party_id", party.to_string());
    edge.insert("participant_id", participant.to_string());
    edge.insert("synchronizer_id", synchronizer_id.to_string());
    edge.insert("last_offset", offset);
    edge.insert("onboarding", kind == "onboarding");
    if let Some(p) = permission {
        edge.insert("permission", p.to_string());
    }
    match kind {
        "revoked" => {
            edge.insert("active", false);
            edge.insert("revoked_offset", offset);
        }
        "added" | "onboarding" => {
            edge.insert("active", true);
            edge.insert("since_offset", offset);
            edge.insert("revoked_offset", Value::None);
        }
        _ => {
            edge.insert("active", true);
        }
    }
    Hosting {
        id: RecordId::new(
            HOSTED_ON,
            Array::from(vec![
                Value::String(party.to_string()),
                Value::String(participant.to_string()),
                Value::String(synchronizer_id.to_string()),
            ]),
        ),
        from: party_id(party),
        to: participant_id(participant),
        data: edge,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ledger_api::v2::{
        Event as EventWrapper, Record, RecordField, Value as DamlValue, value::Sum,
    };

    fn template() -> Identifier {
        Identifier {
            package_id: "#pkg".into(),
            module_name: "Main".into(),
            entity_name: "Asset".into(),
        }
    }

    fn sample_tx() -> Transaction {
        let created = CreatedEvent {
            offset: 10,
            node_id: 1,
            contract_id: "cid-new".into(),
            template_id: Some(template()),
            signatories: vec!["alice::1220".into()],
            witness_parties: vec!["alice::1220".into(), "bob::1220".into()],
            create_arguments: Some(Record {
                record_id: None,
                fields: vec![RecordField {
                    label: "owner".into(),
                    value: Some(DamlValue {
                        sum: Some(Sum::Party("alice::1220".into())),
                    }),
                }],
            }),
            ..Default::default()
        };
        let exercised = ExercisedEvent {
            offset: 10,
            node_id: 0,
            contract_id: "cid-old".into(),
            choice: "Transfer".into(),
            acting_parties: vec!["alice::1220".into()],
            witness_parties: vec!["alice::1220".into()],
            consuming: true,
            last_descendant_node_id: 1,
            ..Default::default()
        };
        Transaction {
            offset: 10,
            update_id: "u1".into(),
            events: vec![
                EventWrapper {
                    event: Some(Event::Exercised(exercised)),
                },
                EventWrapper {
                    event: Some(Event::Created(created)),
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn transaction_produces_records_and_edges() {
        let b = transaction_to_batch(&sample_tx());
        assert_eq!(b.max_offset, Some(10));
        assert_eq!(b.transactions.len(), 1);
        assert_eq!(b.transactions[0].id, transaction_id(10));
        assert_eq!(b.created.len(), 1);
        assert_eq!(b.created[0].id, created_id("cid-new"));
        assert_eq!(b.exercised[0].id, exercised_id(10, 0));
        // exercise is the root; the created contract is its consequence
        assert_eq!(b.action.len(), 1);
        assert_eq!(b.action[0].to, exercised_id(10, 0));
        assert_eq!(b.consequence.len(), 1);
        assert_eq!(b.consequence[0].from, exercised_id(10, 0));
        assert_eq!(b.consequence[0].to, created_id("cid-new"));
        assert_eq!(b.target[0].to, created_id("cid-old"));
        assert_eq!(b.consumes.len(), 1);
        assert_eq!(b.parties[0].id, party_id("alice::1220"));
        assert_eq!(b.requested[0].to, transaction_id(10));
    }

    #[test]
    fn templates_carry_package_name_and_link() {
        let mut tx = sample_tx();
        let pkg = Identifier {
            package_id: "pkg-abc".into(),
            ..template()
        };
        for e in &mut tx.events {
            match &mut e.event {
                Some(Event::Created(c)) => {
                    c.template_id = Some(pkg.clone());
                    c.package_name = "my-assets".into();
                }
                Some(Event::Exercised(x)) => {
                    x.template_id = Some(pkg.clone());
                    x.package_name = "my-assets".into();
                }
                _ => {}
            }
        }
        let b = transaction_to_batch(&tx);
        assert_eq!(b.package_refs, BTreeSet::from(["pkg-abc".to_string()]));
        for row in [&b.created[0], &b.exercised[0]] {
            let t = row.data.get("template").expect("template");
            let sql = t.to_sql();
            assert!(sql.contains("package_name: 'my-assets'"), "{sql}");
            assert!(sql.contains("package: package:"), "{sql}");
        }
        assert!(b.packages.is_empty());
    }

    #[test]
    fn signatories_are_an_array_and_arguments_nested() {
        let b = transaction_to_batch(&sample_tx());
        let data = &b.created[0].data;
        assert!(matches!(data.get("signatories"), Some(Value::Array(a)) if a.len() == 1));
        match data.get("create_arguments") {
            Some(Value::Object(o)) => {
                assert_eq!(o.get("owner"), Some(&Value::String("alice::1220".into())))
            }
            other => panic!("expected nested object, got {other:?}"),
        }
        assert_eq!(data.get("name"), Some(&Value::String("Asset@10".into())));
    }

    #[test]
    fn events_record_their_witness_parties() {
        let b = transaction_to_batch(&sample_tx());
        let witnesses = |data: &Object| match data.get("witness_parties") {
            Some(Value::Array(a)) => a.len(),
            other => panic!("expected an array, got {other:?}"),
        };
        assert_eq!(witnesses(&b.created[0].data), 2);
        assert_eq!(witnesses(&b.exercised[0].data), 1);
    }

    fn topology_tx() -> TopologyTransaction {
        use ledger_api::v2::{
            ParticipantAuthorizationAdded, ParticipantAuthorizationRevoked, TopologyEvent,
        };
        TopologyTransaction {
            update_id: "t1".into(),
            offset: 20,
            synchronizer_id: "sync::1220".into(),
            events: vec![
                TopologyEvent {
                    event: Some(TopologyKind::ParticipantAuthorizationAdded(
                        ParticipantAuthorizationAdded {
                            party_id: "alice::1220".into(),
                            participant_id: "PAR::participant1::1220".into(),
                            participant_permission: ParticipantPermission::Submission as i32,
                        },
                    )),
                },
                TopologyEvent {
                    event: Some(TopologyKind::ParticipantAuthorizationRevoked(
                        ParticipantAuthorizationRevoked {
                            party_id: "alice::1220".into(),
                            participant_id: "PAR::participant2::1220".into(),
                        },
                    )),
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn topology_produces_log_records_and_hosting_changes() {
        let b = topology_to_batch(&topology_tx());
        assert_eq!(b.max_offset, Some(20));
        assert_eq!(b.topology_events.len(), 2);
        assert_eq!(b.parties.len(), 1);
        assert_eq!(b.participants.len(), 2);
        assert_eq!(
            b.participants[0].data.get("name"),
            Some(&Value::String("participant1".into()))
        );
        let added = &b.topology_events[0].data;
        assert_eq!(added.get("kind"), Some(&Value::String("added".into())));
        assert_eq!(
            added.get("permission"),
            Some(&Value::String("submission".into()))
        );
        assert_eq!(
            added.get("party"),
            Some(&Value::RecordId(party_id("alice::1220")))
        );
        assert_eq!(b.hosting.len(), 2);
        assert_eq!(b.hosting[0].data.get("active"), Some(&Value::Bool(true)));
        assert_eq!(b.hosting[1].data.get("active"), Some(&Value::Bool(false)));
        assert!(b.hosting[1].data.get("permission").is_none());
    }

    #[test]
    fn hosting_edge_is_keyed_by_synchronizer() {
        let b = topology_to_batch(&topology_tx());
        let id = &b.hosting[0].id;
        assert_eq!(
            id,
            &RecordId::new(
                HOSTED_ON,
                Array::from(vec![
                    Value::String("alice::1220".into()),
                    Value::String("PAR::participant1::1220".into()),
                    Value::String("sync::1220".into()),
                ])
            )
        );
        assert_eq!(
            b.hosting[0].data.get("synchronizer_id"),
            Some(&Value::String("sync::1220".into()))
        );
    }

    #[test]
    fn transaction_creates_record_their_synchronizer() {
        let mut tx = sample_tx();
        tx.synchronizer_id = "global::1220".into();
        let b = transaction_to_batch(&tx);
        assert_eq!(b.locations.len(), 1);
        let l = &b.locations[0];
        assert_eq!(l.id, created_id("cid-new"));
        assert_eq!(
            l.data.get("synchronizer_id"),
            Some(&Value::String("global::1220".into()))
        );
        assert_eq!(l.data.get("in_flight"), Some(&Value::Bool(false)));
        assert_eq!(
            l.data.get("location_seq"),
            Some(&Value::Number(Number::Int(1)))
        );
    }

    fn reassignment(event: ReassignmentKind) -> Reassignment {
        Reassignment {
            offset: 30,
            events: vec![ledger_api::v2::ReassignmentEvent { event: Some(event) }],
            ..Default::default()
        }
    }

    #[test]
    fn unassign_marks_in_flight_and_never_consumes() {
        let b = reassignment_to_batch(&reassignment(ReassignmentKind::Unassigned(
            ledger_api::v2::UnassignedEvent {
                contract_id: "cid-old".into(),
                source: "a".into(),
                target: "b".into(),
                reassignment_counter: 2,
                ..Default::default()
            },
        )));
        assert_eq!(b.max_offset, Some(30));
        assert!(b.consumes.is_empty() && b.created.is_empty() && b.created_if_new.is_empty());
        let l = &b.locations[0].data;
        assert_eq!(l.get("in_flight"), Some(&Value::Bool(true)));
        assert_eq!(l.get("synchronizer_id"), Some(&Value::String("a".into())));
        assert_eq!(l.get("reassigning_to"), Some(&Value::String("b".into())));
        assert_eq!(l.get("location_seq"), Some(&Value::Number(Number::Int(4))));
    }

    #[test]
    fn assign_writes_the_contract_if_new_and_its_location() {
        let created = CreatedEvent {
            offset: 30,
            contract_id: "cid-x".into(),
            template_id: Some(template()),
            ..Default::default()
        };
        let b = reassignment_to_batch(&reassignment(ReassignmentKind::Assigned(
            ledger_api::v2::AssignedEvent {
                source: "a".into(),
                target: "b".into(),
                reassignment_counter: 2,
                created_event: Some(created),
                ..Default::default()
            },
        )));
        assert!(b.created.is_empty());
        assert_eq!(b.created_if_new.len(), 1);
        assert_eq!(
            b.created_if_new[0].data.get("from_assign"),
            Some(&Value::Bool(true))
        );
        assert!(b.package_refs.contains("#pkg"));
        let l = &b.locations[0].data;
        assert_eq!(l.get("synchronizer_id"), Some(&Value::String("b".into())));
        assert_eq!(l.get("in_flight"), Some(&Value::Bool(false)));
        assert_eq!(l.get("reassigning_to"), Some(&Value::None));
        // The assign of a reassignment sorts after its unassign (seq 4).
        assert_eq!(l.get("location_seq"), Some(&Value::Number(Number::Int(5))));
    }

    #[test]
    fn checkpoints_write_nothing() {
        let r = GetUpdatesResponse {
            update: Some(Update::OffsetCheckpoint(ledger_api::v2::OffsetCheckpoint {
                offset: 9,
                synchronizer_times: vec![],
            })),
        };
        assert!(update_to_batch(&r).is_empty());
    }

    #[test]
    fn batches_merge() {
        let mut a = transaction_to_batch(&sample_tx());
        let mut tx = sample_tx();
        tx.offset = 12;
        a.extend(transaction_to_batch(&tx));
        assert_eq!(a.transactions.len(), 2);
        assert_eq!(a.max_offset, Some(12));
    }
}
