//! Blocks carrying the Fee Assets `FeeAsset` policy (bit 6) must reach block
//! consumers. Released `fuel-tx` 0.66.5 rejects the bit, so a reader built on
//! it fails the whole block and cannot advance past it.

use fuel_core::{
    chain_config::{
        CoinConfig,
        StateConfig,
        TESTNET_WALLET_SECRETS,
    },
    service::{
        Config,
        FuelService,
    },
};
use fuel_core_client::client::FuelClient;
use fuel_core_types::{
    fuel_crypto::SecretKey,
    fuel_tx::{
        AssetId,
        Input,
        Output,
        Transaction,
        TransactionBuilder,
        TxId,
        UniqueIdentifier,
        field::Policies as _,
        policies::PolicyType,
    },
    fuel_types::{
        BlockHeight,
        ChainId,
        canonical::Serialize,
    },
};
use fuel_receipts_manager::{
    adapters::graphql_event_adapter::{
        DEFAULT_PULL_BLOCK_INTERVAL,
        GraphqlEventAdapterConfig,
        create_graphql_event_adapter,
    },
    port::{
        Fetcher,
        FinalizedBlock,
    },
};
use futures::StreamExt;
use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

const FUEL: AssetId = AssetId::new([42; 32]);
const COIN_AMOUNT: u64 = 1_000_000_000;

/// What the test expects in each produced block.
struct Expected {
    name: &'static str,
    mints: usize,
    /// Whether released `fuel-tx` 0.66.5 can decode every transaction.
    released_decoder_ok: bool,
}

const EXPECTED: [Expected; 4] = [
    Expected {
        name: "FUEL price announcement",
        mints: 2,
        released_decoder_ok: true,
    },
    Expected {
        name: "explicit ETH FeeAsset policy",
        mints: 1,
        released_decoder_ok: false,
    },
    Expected {
        name: "mixed ETH and FUEL payments",
        mints: 2,
        released_decoder_ok: false,
    },
    Expected {
        name: "ordinary ETH payment",
        mints: 1,
        released_decoder_ok: true,
    },
];

struct Wallet {
    key: SecretKey,
    coins: Vec<CoinConfig>,
}

impl Wallet {
    fn new() -> Self {
        let key: SecretKey = TESTNET_WALLET_SECRETS[0].parse().unwrap();
        let owner = Input::owner(&key.public_key());
        let coin = |index: u8, asset_id| CoinConfig {
            tx_id: [index; 32].into(),
            owner: owner.into(),
            amount: COIN_AMOUNT,
            asset_id,
            ..Default::default()
        };
        let coins = vec![
            coin(1, AssetId::BASE),
            coin(2, AssetId::BASE),
            coin(3, FUEL),
            coin(4, AssetId::BASE),
        ];
        Self { key, coins }
    }

    /// Spends coin `index` with a script that returns. `fee_asset` adds the
    /// signed `FeeAsset` policy selecting the Change output.
    fn payment(&self, index: usize, fee_asset: bool, chain_id: ChainId) -> Transaction {
        let coin = &self.coins[index];
        let owner = Input::owner(&self.key.public_key());
        let mut builder = TransactionBuilder::script(
            fuel_core_types::fuel_asm::op::ret(1).to_bytes().to_vec(),
            vec![],
        );
        builder
            .with_chain_id(chain_id)
            .script_gas_limit(10_000)
            .max_fee_limit(COIN_AMOUNT / 2)
            .add_unsigned_coin_input(
                self.key,
                coin.utxo_id(),
                coin.amount,
                coin.asset_id,
                Default::default(),
            )
            .add_output(Output::change(owner, 0, coin.asset_id));
        if fee_asset {
            builder.fee_asset(0);
        }
        builder.finalize_as_transaction()
    }
}

async fn start_node(wallet: &Wallet) -> FuelService {
    let mut state = StateConfig::local_testnet();
    state.coins = wallet.coins.clone();
    let mut config = Config::local_node_with_state_config(state);
    config.block_production = fuel_core::service::config::Trigger::Never;
    config.block_producer.enable_fee_assets = true;
    config
        .block_producer
        .fee_asset_rates
        .insert(FUEL, 5.try_into().unwrap());
    // A positive base price lets the first block announce the FUEL rate.
    config.gas_price_config.starting_exec_gas_price = 1;
    config.gas_price_config.min_exec_gas_price = 1;
    FuelService::new_node(config).await.unwrap()
}

/// Submits `txs` and produces one block containing them.
async fn produce(client: &FuelClient, txs: &[Transaction]) -> BlockHeight {
    for tx in txs {
        client.submit(tx).await.unwrap();
    }
    client.produce_blocks(1, None).await.unwrap()
}

fn fetcher(client: Arc<FuelClient>) -> impl Fetcher {
    create_graphql_event_adapter(GraphqlEventAdapterConfig {
        client,
        heartbeat_capacity: NonZeroUsize::new(10).unwrap(),
        event_capacity: NonZeroUsize::new(10).unwrap(),
        blocks_request_batch_size: 10,
        blocks_request_concurrency: 10,
        pending_blocks_limit: 1000,
        pull_block_interval: DEFAULT_PULL_BLOCK_INTERVAL,
    })
}

/// Checks a decoded block against the node: same height, transaction IDs in
/// order, matching status IDs, and the expected number of Mints.
async fn check_block(
    client: &FuelClient,
    chain_id: &ChainId,
    height: BlockHeight,
    block: &FinalizedBlock,
    expected: &Expected,
    path: &str,
) {
    let name = expected.name;
    assert_eq!(*block.header.height(), height, "{path}: {name}");
    let node_ids: Vec<TxId> = client
        .block_by_height(height)
        .await
        .unwrap()
        .unwrap()
        .transactions
        .into_iter()
        .collect();
    let decoded_ids: Vec<TxId> = block
        .transactions
        .iter()
        .map(|tx| tx.id(chain_id))
        .collect();
    let status_ids: Vec<TxId> = block.statuses.iter().map(|s| s.id).collect();
    assert_eq!(decoded_ids, node_ids, "{path}: {name} transaction IDs");
    assert_eq!(status_ids, node_ids, "{path}: {name} status IDs");
    let mints = block.transactions.iter().filter(|tx| tx.is_mint()).count();
    assert_eq!(mints, expected.mints, "{path}: {name} Mint count");
}

#[tokio::test]
async fn fee_asset_blocks__decode_on_range_and_subscription_paths() {
    let wallet = Wallet::new();
    let node = start_node(&wallet).await;
    let client = Arc::new(FuelClient::from(node.bound_address));
    let chain_id = client
        .chain_info()
        .await
        .unwrap()
        .consensus_parameters
        .chain_id();

    // The live subscription path decodes postcard `ImportResult`s.
    let mut live = fetcher(client.clone()).finalized_blocks_stream().unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let explicit_eth = wallet.payment(0, true, chain_id);
    let mixed_eth = wallet.payment(1, false, chain_id);
    let mixed_fuel = wallet.payment(2, true, chain_id);
    let ordinary_eth = wallet.payment(3, false, chain_id);
    let heights = [
        produce(&client, &[]).await,
        produce(&client, &[explicit_eth]).await,
        produce(&client, &[mixed_eth, mixed_fuel]).await,
        produce(&client, &[ordinary_eth]).await,
    ];

    for (height, expected) in heights.iter().zip(&EXPECTED) {
        let block = tokio::time::timeout(Duration::from_secs(10), live.next())
            .await
            .expect("live block")
            .expect("live stream ended");
        check_block(
            &client,
            &chain_id,
            *height,
            &block,
            expected,
            "subscription",
        )
        .await;
    }

    // The range path decodes `rawPayload` from the GraphQL `blocks` query.
    let range = *heights[0]..=*heights[3];
    let blocks: Vec<_> = fetcher(client.clone())
        .finalized_blocks_for_range(range)
        .collect()
        .await;
    assert_eq!(blocks.len(), EXPECTED.len());
    for ((block, height), expected) in blocks.iter().zip(heights).zip(&EXPECTED) {
        let block = block.as_ref().expect(expected.name);
        check_block(&client, &chain_id, height, block, expected, "range").await;

        // Every transaction is valid under the node's rules, and the released
        // decoder fails exactly the blocks that carry the new policy.
        let released_ok = block.transactions.iter().all(|tx| {
            use fuel_types_released::canonical::Deserialize as _;
            fuel_tx_released::Transaction::from_bytes(&tx.to_bytes()).is_ok()
        });
        assert_eq!(
            released_ok, expected.released_decoder_ok,
            "released decoder on {}",
            expected.name
        );
    }

    // The decoded explicit-ETH Script still carries the policy word.
    let explicit = &blocks[1].as_ref().unwrap().transactions[0];
    let Transaction::Script(script) = explicit.as_ref() else {
        panic!("expected a Script");
    };
    assert_eq!(script.policies().get(PolicyType::FeeAsset), Some(0));
}
