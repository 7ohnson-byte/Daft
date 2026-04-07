pub mod flight_client;

use std::collections::HashMap;

use common_error::DaftResult;
use daft_core::prelude::SchemaRef;
use daft_micropartition::MicroPartition;

use crate::client::flight_client::ShuffleFlightClient;

pub struct FlightClientManager {
    clients: HashMap<String, ShuffleFlightClient>,
}

impl FlightClientManager {
    pub fn new() -> Self {
        Self {
            clients: HashMap::new(),
        }
    }

    pub async fn fetch_partition(
        &mut self,
        shuffle_id: u64,
        server_address: &str,
        partition_ref_id: u64,
        schema: SchemaRef,
    ) -> DaftResult<MicroPartition> {
        let client = self
            .clients
            .entry(server_address.to_string())
            .or_insert_with(|| ShuffleFlightClient::new(server_address.to_string()));
        client
            .get_partition(shuffle_id, partition_ref_id, schema)
            .await
    }
}

impl Default for FlightClientManager {
    fn default() -> Self {
        Self::new()
    }
}
