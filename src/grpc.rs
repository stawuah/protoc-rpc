use crate::{event, health::Health, proto, replay::EventLog, state::AccountStore};
use futures::Stream;
use std::{collections::HashSet, pin::Pin};
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct DataPlaneService {
    pub log: EventLog,
    pub accounts: AccountStore,
    pub health: Health,
}

fn commitment(value: event::Commitment) -> i32 {
    use event::Commitment::*;
    match value {
        Incomplete => 1,
        Processed => 2,
        Confirmed => 3,
        Finalized => 4,
        Dead => 5,
        RolledBack => 6,
    }
}
fn to_proto(event: event::ChainEvent) -> proto::ChainEvent {
    let m = event.meta;
    proto::ChainEvent {
        meta: Some(proto::EventMeta {
            event_id: m.event_id,
            region: m.region,
            source: m.source,
            sequence: m.sequence,
            slot: m.slot,
            parent_slot: m.parent_slot,
            commitment: commitment(m.commitment),
            observed_at_unix_nanos: m.observed_at_unix_nanos,
        }),
        kind: event.kind,
        payload: event.payload,
        account_keys: event.account_keys,
        program_ids: event.program_ids,
    }
}
fn matches_filter(
    event: &event::ChainEvent,
    accounts: &HashSet<String>,
    programs: &HashSet<String>,
    kinds: &HashSet<String>,
) -> bool {
    (accounts.is_empty() || event.account_keys.iter().any(|v| accounts.contains(v)))
        && (programs.is_empty() || event.program_ids.iter().any(|v| programs.contains(v)))
        && (kinds.is_empty() || kinds.contains(&event.kind))
}

#[tonic::async_trait]
impl proto::data_plane_server::DataPlane for DataPlaneService {
    type SubscribeStream = Pin<Box<dyn Stream<Item = Result<proto::ChainEvent, Status>> + Send>>;
    async fn subscribe(
        &self,
        request: Request<proto::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let req = request.into_inner();
        let accounts: HashSet<_> = req.accounts.into_iter().collect();
        let programs: HashSet<_> = req.programs.into_iter().collect();
        let kinds: HashSet<_> = req.kinds.into_iter().collect();
        let replay = self
            .log
            .replay_after(req.after_sequence)
            .map_err(|e| Status::out_of_range(e.to_string()))?;
        let mut live = self.log.subscribe();
        let output = async_stream::try_stream! {
            for event in replay { if matches_filter(&event, &accounts, &programs, &kinds) { yield to_proto(event); } }
            loop {
                match live.recv().await {
                    Ok(event) if matches_filter(&event, &accounts, &programs, &kinds) => yield to_proto(event),
                    Ok(_) => {},
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => Err(Status::data_loss(format!("stream lagged by {n} events")))?,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        };
        Ok(Response::new(Box::pin(output)))
    }
    async fn get_account(
        &self,
        request: Request<proto::AccountRequest>,
    ) -> Result<Response<proto::AccountSnapshot>, Status> {
        let req = request.into_inner();
        let value = self
            .accounts
            .latest_at(&req.pubkey, req.min_context_slot)
            .ok_or_else(|| Status::not_found("account or requested context slot unavailable"))?;
        Ok(Response::new(proto::AccountSnapshot {
            pubkey: value.pubkey,
            owner: value.owner,
            data: value.data.to_vec(),
            lamports: value.lamports,
            slot: value.slot,
            write_version: value.write_version,
            commitment: commitment(value.commitment),
        }))
    }
    async fn health(
        &self,
        _: Request<proto::HealthRequest>,
    ) -> Result<Response<proto::HealthResponse>, Status> {
        Ok(Response::new(proto::HealthResponse {
            state: format!("{:?}", self.health.state()),
            latest_slot: self.health.latest_slot(),
            replay_head: self.log.head(),
        }))
    }
}
