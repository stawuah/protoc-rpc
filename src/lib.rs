pub mod config;
pub mod event;
pub mod gateway;
pub mod grpc;
pub mod health;
pub mod ingest;
pub mod replay;
#[cfg(feature = "shred-ingest")]
pub mod shred_ingest;
pub mod state;
pub mod submission;

pub mod proto {
    tonic::include_proto!("protoc_rpc.v1");
}
