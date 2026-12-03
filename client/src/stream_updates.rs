use crate::utils::build_filters_by_party_with_identifiers;
use anyhow::{Context, Result};
use ledger_api::v2::{
    EventFormat, GetUpdatesRequest, Identifier, ParticipantAuthorizationTopologyFormat,
    TopologyFormat, TransactionFormat, TransactionShape, UpdateFormat,
    update_service_client::UpdateServiceClient,
};
use tonic::metadata::MetadataValue;
use tracing::{debug, error, info};

/// Streams ledger updates for the given parties, starting after `begin_exclusive` offset.
/// `end_inclusive` is optional; if set, the stream will end at that offset.
/// `template_filters` is optional; if provided, only events matching those templates are streamed.
/// The stream carries transactions and reassignments (unassignments and
/// assignments of contracts between synchronizers).
/// With `include_topology`, the stream also carries topology transactions
/// (party-to-participant authorization changes) for the same parties.
pub async fn stream_updates(
    access_token: Option<&str>,
    begin_exclusive: i64,
    end_inclusive: Option<i64>,
    parties: Vec<String>,
    url: String,
    template_filters: Option<&[Identifier]>,
    include_topology: bool,
) -> Result<tonic::Streaming<ledger_api::v2::GetUpdatesResponse>> {
    info!(
        "Starting stream_updates at {}:{}: url={}, begin_exclusive={}, end_inclusive={:?}, parties={:?}, template_filters={:?}",
        file!(),
        line!(),
        url,
        begin_exclusive,
        end_inclusive,
        parties,
        template_filters
    );

    debug!(
        "Connecting to update service at {}:{}: {}",
        file!(),
        line!(),
        url
    );
    let mut client = match UpdateServiceClient::connect(url.clone())
        .await
        .map(|c| c.max_decoding_message_size(64 * 1024 * 1024))
    {
        Ok(c) => {
            debug!(
                "Successfully connected to update service at {}:{}",
                file!(),
                line!()
            );
            c
        }
        Err(e) => {
            error!(
                "Failed to connect to update service at {}:{}: {:?}",
                file!(),
                line!(),
                e
            );
            return Err(anyhow::anyhow!(
                "Failed to connect to update service at {}: {}",
                url,
                e
            ));
        }
    };

    let include_topology_events = include_topology.then(|| TopologyFormat {
        include_participant_authorization_events: Some(ParticipantAuthorizationTopologyFormat {
            parties: parties.clone(),
        }),
    });

    let filters_by_party = build_filters_by_party_with_identifiers(&parties, template_filters);
    debug!(
        "Built filters_by_party at {}:{}: {:?}",
        file!(),
        line!(),
        filters_by_party
    );

    let event_format = EventFormat {
        filters_by_party,
        filters_for_any_party: None,
        verbose: true,
    };

    let transaction_format = TransactionFormat {
        event_format: Some(event_format.clone()),
        transaction_shape: TransactionShape::LedgerEffects as i32,
    };

    let update_format = UpdateFormat {
        include_transactions: Some(transaction_format),
        // Unassignments and assignments of the same parties' contracts, so a
        // contract's moves between synchronizers show up on the stream.
        include_reassignments: Some(event_format),
        include_topology_events,
        include_transactions_and_reassignments: None,
    };

    let request = GetUpdatesRequest {
        begin_exclusive,
        end_inclusive,
        update_format: Some(update_format),
        ..Default::default()
    };
    debug!(
        "Created GetUpdatesRequest at {}:{}: {:?}",
        file!(),
        line!(),
        request
    );

    let mut req = tonic::Request::new(request);
    if let Some(token) = access_token {
        debug!(
            "Adding authorization token to request at {}:{}",
            file!(),
            line!()
        );
        let meta = MetadataValue::try_from(format!("Bearer {}", token))
            .with_context(|| "Failed to parse access token for metadata")?;
        req.metadata_mut().insert("authorization", meta);
    } else {
        debug!("No access token provided at {}:{}", file!(), line!());
    }

    debug!("Sending get_updates request at {}:{}", file!(), line!());
    let response = match client.get_updates(req).await {
        Ok(resp) => {
            info!(
                "Successfully initiated updates stream at {}:{}",
                file!(),
                line!()
            );
            resp
        }
        Err(e) => {
            // Log only the gRPC code and message: the full `Status` also
            // carries the encoded error details as a long byte dump.
            error!(
                "Failed to get updates from ledger at {}:{}: {:?}: {}",
                file!(),
                line!(),
                e.code(),
                e.message()
            );
            return Err(anyhow::anyhow!(
                "Failed to get updates from ledger: {:?}: {}",
                e.code(),
                e.message()
            ));
        }
    };

    Ok(response.into_inner())
}
