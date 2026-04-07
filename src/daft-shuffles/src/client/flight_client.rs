use std::sync::Arc;

use arrow_flight::{Ticket, client::FlightClient};
use common_error::{DaftError, DaftResult};
use daft_core::{prelude::SchemaRef, series::Series};
use daft_micropartition::MicroPartition;
use daft_recordbatch::RecordBatch;
use daft_schema::field::FieldRef;
use futures::StreamExt;
use tonic::transport::Endpoint;

#[allow(clippy::large_enum_variant)]
enum ClientState {
    // The address of the flight server
    Uninitialized(String),
    // The address of the flight server and the flight client
    Initialized(String, FlightClient),
}

pub struct ShuffleFlightClient {
    inner: ClientState,
}

impl ShuffleFlightClient {
    pub fn new(address: String) -> Self {
        Self {
            inner: ClientState::Uninitialized(address),
        }
    }

    async fn connect(&mut self) -> DaftResult<(&str, &mut FlightClient)> {
        if let ClientState::Uninitialized(address) = &mut self.inner {
            let endpoint = Endpoint::from_shared(address.clone()).map_err(|e| {
                DaftError::External(format!("Failed to create endpoint: {:?}", e).into())
            })?;
            let channel = endpoint.connect().await.map_err(|e| {
                DaftError::External(format!("Failed to connect to endpoint: {:?}", e).into())
            })?;
            let client = FlightClient::new(channel);
            let inner = client.into_inner().max_decoding_message_size(usize::MAX);
            self.inner = ClientState::Initialized(
                std::mem::take(address),
                FlightClient::new_from_inner(inner),
            );
        }
        match &mut self.inner {
            ClientState::Uninitialized(_) => unreachable!("Client should be initialized"),
            ClientState::Initialized(address, client) => Ok((address, client)),
        }
    }

    /// Get a stream of RecordBatches from a remote shuffle server
    pub async fn get_partition(
        &mut self,
        shuffle_id: u64,
        partition_ref_id: u64,
        schema: SchemaRef,
    ) -> DaftResult<MicroPartition> {
        let ticket = Ticket::new(format!("{}:{}", shuffle_id, partition_ref_id));
        let (address, client) = self.connect().await?;
        let mut stream = client.do_get(ticket).await.map_err(|e| {
            DaftError::External(
                format!(
                    "Error fetching partition ref {} from shuffle {} at {}. {}",
                    partition_ref_id, shuffle_id, address, e
                )
                .into(),
            )
        })?;
        let fields: Vec<FieldRef> = schema
            .fields()
            .iter()
            .map(|field| Arc::new(field.clone()))
            .collect();
        let mut record_batches = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| DaftError::External(e.to_string().into()))?;
            let columns = fields
                .iter()
                .zip(batch.columns())
                .map(|(field, array)| Series::from_arrow(field.clone(), array.clone()))
                .collect::<DaftResult<Vec<_>>>()?;
            record_batches.push(RecordBatch::new_with_size(
                schema.clone(),
                columns,
                batch.num_rows(),
            )?);
        }
        Ok(MicroPartition::new_loaded(
            schema,
            Arc::new(record_batches),
            None,
        ))
    }
}
